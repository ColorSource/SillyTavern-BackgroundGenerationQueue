/* eslint-env node */

const { randomUUID } = require('node:crypto');

const JOB_TTL_MS = 60 * 60 * 1000;
const ACTIVE_JOB_TIMEOUT_MS = 30 * 60 * 1000;

const ENDPOINTS = Object.freeze({
    'chat-completions': '/api/backends/chat-completions/generate',
    'text-completions': '/api/backends/text-completions/generate',
    'kobold': '/api/backends/kobold/generate',
    'novelai': '/api/novelai/generate',
});

/**
 * @typedef {object} JobEvent
 * @property {number} seq
 * @property {string} event
 * @property {string} data
 */

/**
 * @typedef {object} Job
 * @property {string} id
 * @property {string} kind
 * @property {string} endpoint
 * @property {string} userHandle
 * @property {'running' | 'completed' | 'failed' | 'cancelled'} state
 * @property {Date} createdAt
 * @property {Date | null} finishedAt
 * @property {Date} updatedAt
 * @property {AbortController} controller
 * @property {Set<import('express').Response>} subscribers
 * @property {JobEvent[]} events
 * @property {number} nextSeq
 * @property {string} buffer
 * @property {string | null} errorMessage
 */

/** @type {Map<string, Job>} */
const jobs = new Map();

function dedupe(values) {
    return Array.from(new Set(values.filter(Boolean)));
}

function isWildcardAddress(address) {
    return ['0.0.0.0', '::', '::0', '::ffff:0.0.0.0'].includes(String(address || ''));
}

function formatHost(address) {
    if (address.includes(':') && !address.startsWith('[')) {
        return `[${address}]`;
    }

    return address;
}

function getBaseUrls(request) {
    const protocol = request.socket.encrypted ? 'https' : 'http';
    const port = Number(request.socket.localPort || 0);
    const hostHeader = request.get('host');
    const localAddress = String(request.socket.localAddress || '');

    return dedupe([
        hostHeader ? `${protocol}://${hostHeader}` : '',
        localAddress && !isWildcardAddress(localAddress) ? `${protocol}://${formatHost(localAddress)}:${port}` : '',
        port ? `${protocol}://127.0.0.1:${port}` : '',
        port ? `${protocol}://[::1]:${port}` : '',
    ]);
}

function getForwardHeaders(request) {
    const headers = {
        'Content-Type': 'application/json',
    };

    if (request.headers.cookie) {
        headers.cookie = request.headers.cookie;
    }

    if (request.headers['x-csrf-token']) {
        headers['x-csrf-token'] = request.headers['x-csrf-token'];
    }

    if (request.headers.authorization) {
        headers.authorization = request.headers.authorization;
    }

    return headers;
}

async function fetchInternal(request, endpoint, payload, signal) {
    let lastError = null;

    for (const baseUrl of getBaseUrls(request)) {
        try {
            const url = new URL(endpoint, baseUrl).toString();
            return await fetch(url, {
                method: 'POST',
                headers: getForwardHeaders(request),
                body: JSON.stringify(payload),
                signal,
            });
        } catch (error) {
            lastError = error;
        }
    }

    throw lastError || new Error('No internal base URL available.');
}

function toEventPayload(payload, statusCode) {
    if (typeof payload === 'string') {
        try {
            JSON.parse(payload);
            return payload;
        } catch {
            if (statusCode >= 400) {
                return JSON.stringify({ error: { message: payload || `Request failed with status ${statusCode}` }, status: statusCode });
            }

            return JSON.stringify({ message: payload });
        }
    }

    if (payload && typeof payload === 'object') {
        return JSON.stringify(payload);
    }

    return JSON.stringify({ message: String(payload ?? '') });
}

function parseSseChunk(chunk) {
    let event = '';
    let data = '';

    for (const line of chunk.split(/\r\n|\n|\r/g)) {
        if (!line || line.startsWith(':')) {
            continue;
        }

        const match = /([^:]+)(?:: ?(.*))?/.exec(line);
        if (!match) {
            continue;
        }

        const field = match[1];
        const value = match[2] || '';

        if (field === 'event') {
            event = value;
        }

        if (field === 'data') {
            data += value;
            data += '\n';
        }
    }

    if (!data) {
        return null;
    }

    if (data.endsWith('\n')) {
        data = data.slice(0, -1);
    }

    return { event, data };
}

function writeEvent(response, event) {
    response.write(`id: ${event.seq}\n`);

    if (event.event) {
        response.write(`event: ${event.event}\n`);
    }

    for (const line of String(event.data).split('\n')) {
        response.write(`data: ${line}\n`);
    }

    response.write('\n');
}

function appendEvent(job, event, data) {
    const jobEvent = {
        seq: job.nextSeq++,
        event,
        data,
    };

    job.events.push(jobEvent);
    job.updatedAt = new Date();

    for (const response of Array.from(job.subscribers)) {
        try {
            writeEvent(response, jobEvent);
        } catch {
            job.subscribers.delete(response);
        }
    }
}

function flushChunkBuffer(job) {
    const chunks = job.buffer.split(/\r\n\r\n|\n\n|\r\r/g);
    job.buffer = chunks.pop() || '';

    for (const chunk of chunks) {
        const parsed = parseSseChunk(chunk);
        if (parsed) {
            appendEvent(job, parsed.event || '', parsed.data);
        }
    }
}

function appendRawChunk(job, chunk) {
    job.buffer += chunk;
    flushChunkBuffer(job);
}

function finishJob(job, state, errorMessage = null) {
    if (job.state !== 'running') {
        return;
    }

    if (job.buffer.trim()) {
        appendEvent(job, '', toEventPayload(job.buffer, 200));
        job.buffer = '';
    }

    job.state = state;
    job.errorMessage = errorMessage;
    job.finishedAt = new Date();
    job.updatedAt = new Date();

    for (const response of Array.from(job.subscribers)) {
        response.end();
    }

    job.subscribers.clear();
}

function serializeJob(job) {
    return {
        id: job.id,
        kind: job.kind,
        state: job.state,
        createdAt: job.createdAt.toISOString(),
        finishedAt: job.finishedAt ? job.finishedAt.toISOString() : null,
        lastEventId: Math.max(job.nextSeq - 1, 0),
        errorMessage: job.errorMessage,
    };
}

async function pumpStream(job, request, payload) {
    try {
        const response = await fetchInternal(request, job.endpoint, payload, job.controller.signal);

        if (!response.ok) {
            const text = await response.text();
            appendEvent(job, '', toEventPayload(text, response.status));
            finishJob(job, 'failed', `Generation failed with status ${response.status}`);
            return;
        }

        if (!response.body) {
            finishJob(job, 'completed');
            return;
        }

        const reader = response.body.getReader();
        while (true) {
            const { done, value } = await reader.read();
            if (done) {
                break;
            }

            appendRawChunk(job, Buffer.from(value).toString('utf8'));
        }

        finishJob(job, 'completed');
    } catch (error) {
        if (job.state === 'cancelled') {
            return;
        }

        appendEvent(job, '', toEventPayload({ error: { message: error.message || 'Background generation failed.' } }, 500));
        finishJob(job, 'failed', error.message || 'Background generation failed.');
    }
}

function startCleanupTimer() {
    const timer = setInterval(() => {
        const now = Date.now();

        for (const [jobId, job] of jobs.entries()) {
            const age = now - job.updatedAt.getTime();
            if (job.state === 'running' && age > ACTIVE_JOB_TIMEOUT_MS) {
                job.controller.abort();
                job.state = 'cancelled';
                job.finishedAt = new Date();
                job.updatedAt = new Date();
                job.errorMessage = 'Background generation timed out.';
                for (const response of Array.from(job.subscribers)) {
                    response.end();
                }
                job.subscribers.clear();
            }

            if (job.state !== 'running' && age > JOB_TTL_MS) {
                jobs.delete(jobId);
            }
        }
    }, 60 * 1000);

    timer.unref?.();
    return timer;
}

let cleanupTimer = null;

async function init(router) {
    if (!cleanupTimer) {
        cleanupTimer = startCleanupTimer();
    }

    router.post('/jobs', async (request, response) => {
        const kind = String(request.body?.kind || '');
        const payload = request.body?.payload;
        const endpoint = ENDPOINTS[kind];

        if (!endpoint) {
            return response.status(400).send({ error: { message: 'Unsupported generation kind.' } });
        }

        if (!payload || typeof payload !== 'object') {
            return response.status(400).send({ error: { message: 'Missing generation payload.' } });
        }

        const job = {
            id: randomUUID(),
            kind,
            endpoint,
            userHandle: String(request.user?.profile?.handle || ''),
            state: 'running',
            createdAt: new Date(),
            finishedAt: null,
            updatedAt: new Date(),
            controller: new AbortController(),
            subscribers: new Set(),
            events: [],
            nextSeq: 1,
            buffer: '',
            errorMessage: null,
        };

        jobs.set(job.id, job);
        response.send(serializeJob(job));
        void pumpStream(job, request, structuredClone(payload));
    });

    router.get('/jobs/:jobId/status', (request, response) => {
        const job = jobs.get(String(request.params.jobId || ''));

        if (!job || job.userHandle !== request.user.profile.handle) {
            return response.sendStatus(404);
        }

        response.send(serializeJob(job));
    });

    router.get('/jobs/:jobId/stream', (request, response) => {
        const job = jobs.get(String(request.params.jobId || ''));

        if (!job || job.userHandle !== request.user.profile.handle) {
            return response.sendStatus(404);
        }

        const after = Number(request.query.after || request.get('last-event-id') || 0);

        response.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
        response.setHeader('Cache-Control', 'no-cache, no-transform');
        response.setHeader('Connection', 'keep-alive');
        response.flushHeaders?.();

        for (const event of job.events) {
            if (event.seq > after) {
                writeEvent(response, event);
            }
        }

        if (job.state !== 'running') {
            return response.end();
        }

        job.subscribers.add(response);
        request.on('close', () => {
            job.subscribers.delete(response);
        });
    });

    router.post('/jobs/:jobId/cancel', (request, response) => {
        const job = jobs.get(String(request.params.jobId || ''));

        if (!job || job.userHandle !== request.user.profile.handle) {
            return response.sendStatus(404);
        }

        if (job.state === 'running') {
            job.controller.abort();
            job.state = 'cancelled';
            job.finishedAt = new Date();
            job.updatedAt = new Date();
            job.errorMessage = 'Cancelled by user.';
            for (const subscriber of Array.from(job.subscribers)) {
                subscriber.end();
            }
            job.subscribers.clear();
        }

        response.send({ ok: true });
    });
}

async function exit() {
    for (const job of jobs.values()) {
        if (job.state === 'running') {
            job.controller.abort();
        }
    }

    jobs.clear();

    if (cleanupTimer) {
        clearInterval(cleanupTimer);
        cleanupTimer = null;
    }
}

module.exports = {
    init,
    exit,
    info: {
        id: 'background-generation-queue',
        name: 'Background Generation Queue',
        description: 'Keeps supported streaming generations running on the server so the browser can reconnect later.',
    },
};
