import { getStreamingReply } from '../../../../openai.js';

const MODULE_NAME = 'background_generation_queue';
const STORAGE_KEY = 'background_generation_queue.pending_job';
const PLUGIN_BASE = '/api/plugins/background-generation-queue';
const BYPASS_HEADER = 'x-bgqueue-bypass';
const DEFAULT_SETTINGS = Object.freeze({
    enabled: true,
    autoResume: true,
});
const ENDPOINT_KINDS = new Map([
    ['/api/backends/chat-completions/generate', 'chat-completions'],
    ['/api/backends/text-completions/generate', 'text-completions'],
    ['/api/backends/kobold/generate', 'kobold'],
    ['/api/novelai/generate', 'novelai'],
]);

let originalFetch = null;
let generationState = null;
let resumeInProgress = false;
let commandsRegistered = false;

function getContext() {
    return SillyTavern.getContext();
}

function getSettings() {
    const context = getContext();
    context.extensionSettings[MODULE_NAME] = SillyTavern.libs.lodash.merge(
        {},
        DEFAULT_SETTINGS,
        context.extensionSettings[MODULE_NAME],
    );
    return context.extensionSettings[MODULE_NAME];
}

function saveSettings() {
    getContext().saveSettingsDebounced();
}

function readPendingJob() {
    try {
        const value = localStorage.getItem(STORAGE_KEY);
        return value ? JSON.parse(value) : null;
    } catch {
        return null;
    }
}

function writePendingJob(record) {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(record));
}

function clearPendingJob(jobId = null) {
    const current = readPendingJob();
    if (jobId && current?.jobId !== jobId) {
        return;
    }

    localStorage.removeItem(STORAGE_KEY);
}

function getHeaderValue(headers, name) {
    if (!headers) {
        return '';
    }

    const lower = name.toLowerCase();

    if (headers instanceof Headers) {
        return headers.get(name) || '';
    }

    if (Array.isArray(headers)) {
        const entry = headers.find(([headerName]) => String(headerName).toLowerCase() === lower);
        return entry ? String(entry[1]) : '';
    }

    for (const [headerName, value] of Object.entries(headers)) {
        if (headerName.toLowerCase() === lower) {
            return String(value);
        }
    }

    return '';
}

function withBypassHeader(headers) {
    const result = new Headers(headers || {});
    result.set(BYPASS_HEADER, '1');
    return result;
}

function isStreamingPayload(kind, payload) {
    if (!payload || typeof payload !== 'object') {
        return false;
    }

    if (kind === 'chat-completions' || kind === 'text-completions') {
        return Boolean(payload.stream);
    }

    return Boolean(payload.streaming);
}

function shouldIntercept(url, init, payload) {
    const settings = getSettings();
    const context = getContext();
    const kind = ENDPOINT_KINDS.get(url.pathname);

    return Boolean(
        settings.enabled
        && !resumeInProgress
        && !context.groupId
        && generationState?.type === 'normal'
        && kind
        && String(init?.method || 'GET').toUpperCase() === 'POST'
        && getHeaderValue(init?.headers, BYPASS_HEADER) !== '1'
        && isStreamingPayload(kind, payload),
    );
}

async function pluginJson(path, options = {}) {
    const response = await originalFetch(`${PLUGIN_BASE}${path}`, {
        ...options,
        headers: withBypassHeader(options.headers),
    });

    if (!response.ok) {
        throw new Error(await response.text() || `Plugin request failed with status ${response.status}`);
    }

    return await response.json();
}

async function pluginFetch(path, options = {}) {
    const response = await originalFetch(`${PLUGIN_BASE}${path}`, {
        ...options,
        headers: withBypassHeader(options.headers),
    });

    if (!response.ok) {
        throw new Error(await response.text() || `Plugin request failed with status ${response.status}`);
    }

    return response;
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

        if (match[1] === 'event') {
            event = match[2] || '';
        }

        if (match[1] === 'data') {
            data += match[2] || '';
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

async function* readSseEvents(response) {
    if (!response.body) {
        return;
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';

    while (true) {
        const { done, value } = await reader.read();
        if (done) {
            break;
        }

        buffer += decoder.decode(value, { stream: true });
        const chunks = buffer.split(/\r\n\r\n|\n\n|\r\r/g);
        buffer = chunks.pop() || '';

        for (const chunk of chunks) {
            const event = parseSseChunk(chunk);
            if (event) {
                yield event;
            }
        }
    }
}

function extractText(kind, parsed) {
    switch (kind) {
        case 'chat-completions':
            return getStreamingReply(parsed, { reasoning: '', images: [], signature: '', toolSignatures: {} }, { overrideShowThoughts: false });
        case 'text-completions':
            return parsed?.choices?.[0]?.text || parsed?.content || '';
        case 'kobold':
        case 'novelai':
            return parsed?.token || '';
        default:
            return '';
    }
}

function extractError(parsed) {
    return parsed?.error?.message || parsed?.message || parsed?.detail || '';
}

async function cancelPendingJob() {
    const record = readPendingJob();
    if (!record?.jobId) {
        return false;
    }

    try {
        await pluginJson(`/jobs/${encodeURIComponent(record.jobId)}/cancel`, {
            method: 'POST',
            headers: getContext().getRequestHeaders(),
        });
    } catch (error) {
        console.error('[BackgroundQueue] Failed to cancel job', error);
    }

    clearPendingJob(record.jobId);
    return true;
}

function watchSignal(signal) {
    if (!(signal instanceof AbortSignal)) {
        return;
    }

    signal.addEventListener('abort', () => {
        const reason = String(signal.reason || '');
        if (/Clicked stop button/i.test(reason)) {
            void cancelPendingJob();
        }
    }, { once: true });
}

async function consumeCompletion(response, jobId) {
    try {
        if (!response.body) {
            clearPendingJob(jobId);
            return;
        }

        const reader = response.body.getReader();
        while (true) {
            const { done } = await reader.read();
            if (done) {
                break;
            }
        }

        clearPendingJob(jobId);
    } catch {
        // Keep the record for later resume.
    }
}

async function interceptStreamingFetch(url, init, payload) {
    const context = getContext();
    const kind = ENDPOINT_KINDS.get(url.pathname);
    const record = {
        jobId: '',
        kind,
        type: generationState?.type || 'normal',
        chatId: String(context.getCurrentChatId() || ''),
        messageId: context.chat.length,
        createdAt: Date.now(),
    };

    let jobId = '';

    try {
        const job = await pluginJson('/jobs', {
            method: 'POST',
            headers: context.getRequestHeaders(),
            body: JSON.stringify({ kind, payload }),
        });

        jobId = job.id;
        record.jobId = jobId;
        writePendingJob(record);
        watchSignal(init?.signal);

        const streamResponse = await pluginFetch(`/jobs/${encodeURIComponent(jobId)}/stream`, {
            method: 'GET',
            headers: context.getRequestHeaders(),
        });

        void consumeCompletion(streamResponse.clone(), jobId);
        return streamResponse;
    } catch (error) {
        if (jobId) {
            try {
                await pluginJson(`/jobs/${encodeURIComponent(jobId)}/cancel`, {
                    method: 'POST',
                    headers: context.getRequestHeaders(),
                });
            } catch {
                // Ignore cancellation cleanup errors.
            }
        }

        clearPendingJob(jobId || null);
        throw error;
    }
}

function installFetchPatch() {
    if (originalFetch) {
        return;
    }

    originalFetch = globalThis.fetch.bind(globalThis);

    globalThis.fetch = async function patchedFetch(input, init = undefined) {
        const requestUrl = typeof input === 'string' || input instanceof URL
            ? new URL(input, window.location.origin)
            : new URL(input.url, window.location.origin);

        let payload = null;
        if (typeof init?.body === 'string') {
            try {
                payload = JSON.parse(init.body);
            } catch {
                payload = null;
            }
        }

        if (!shouldIntercept(requestUrl, init, payload)) {
            return await originalFetch(input, init);
        }

        try {
            return await interceptStreamingFetch(requestUrl, init, payload);
        } catch (error) {
            console.error('[BackgroundQueue] Falling back to direct fetch', error);
            return await originalFetch(input, init);
        }
    };
}

async function ensureResumableMessage(record) {
    const context = getContext();
    const existing = context.chat[record.messageId];

    if (existing && !existing.is_user && !existing.is_system) {
        return record.messageId;
    }

    await context.saveReply({ type: 'normal', getMessage: '...', fromStreaming: true });
    record.messageId = context.chat.length - 1;
    writePendingJob(record);
    await context.saveChat();
    return record.messageId;
}

async function resumePendingJob() {
    const settings = getSettings();
    const record = readPendingJob();
    const context = getContext();

    if (!settings.enabled || !settings.autoResume || resumeInProgress || !record?.jobId) {
        return false;
    }

    if (context.groupId || String(context.getCurrentChatId() || '') !== String(record.chatId || '')) {
        return false;
    }

    resumeInProgress = true;

    try {
        const status = await pluginJson(`/jobs/${encodeURIComponent(record.jobId)}/status`, {
            method: 'GET',
            headers: context.getRequestHeaders(),
        });

        if (['cancelled', 'failed'].includes(status.state)) {
            clearPendingJob(record.jobId);
            if (status.errorMessage) {
                toastr.error(status.errorMessage, 'Background Generation Queue');
            }
            return false;
        }

        const messageId = await ensureResumableMessage(record);
        const message = context.chat[messageId];
        let text = '';

        context.deactivateSendButtons();
        toastr.info('Resuming background generation...', 'Background Generation Queue');

        const response = await pluginFetch(`/jobs/${encodeURIComponent(record.jobId)}/stream`, {
            method: 'GET',
            headers: context.getRequestHeaders(),
        });

        for await (const event of readSseEvents(response)) {
            if (event.data === '[DONE]') {
                break;
            }

            let parsed = null;
            try {
                parsed = JSON.parse(event.data);
            } catch {
                parsed = null;
            }

            if (!parsed) {
                continue;
            }

            const errorMessage = extractError(parsed);
            if (errorMessage) {
                throw new Error(errorMessage);
            }

            text += extractText(record.kind, parsed);
            message.mes = text || '...';
            context.updateMessageBlock(messageId, message);
            context.scrollChatToBottom();
        }

        await context.saveChat();
        clearPendingJob(record.jobId);
        await context.eventSource.emit(context.eventTypes.MESSAGE_RECEIVED, messageId, 'normal');
        await context.eventSource.emit(context.eventTypes.CHARACTER_MESSAGE_RENDERED, messageId, 'normal');
        toastr.success('Background generation finished.', 'Background Generation Queue');
        return true;
    } catch (error) {
        console.error('[BackgroundQueue] Resume failed', error);
        toastr.error(error.message || 'Failed to resume background generation.', 'Background Generation Queue');
        return false;
    } finally {
        context.activateSendButtons();
        resumeInProgress = false;
    }
}

function registerCommands() {
    if (commandsRegistered) {
        return;
    }

    const context = getContext();
    const { SlashCommandParser, SlashCommand, SlashCommandArgument, ARGUMENT_TYPE } = context;

    SlashCommandParser.addCommandObject(SlashCommand.fromProps({
        name: 'bgqueue',
        callback: async (_namedArgs, unnamedArgs) => {
            const rawAction = Array.isArray(unnamedArgs) ? unnamedArgs[0] : unnamedArgs;
            const action = String(rawAction || 'status').trim().toLowerCase();
            const settings = getSettings();

            if (action === 'on') {
                settings.enabled = true;
                saveSettings();
                toastr.success('Background queue enabled.', 'Background Generation Queue');
                return 'enabled';
            }

            if (action === 'off') {
                settings.enabled = false;
                saveSettings();
                toastr.info('Background queue disabled.', 'Background Generation Queue');
                return 'disabled';
            }

            if (action === 'cancel') {
                const cancelled = await cancelPendingJob();
                return cancelled ? 'cancelled' : 'no active background job';
            }

            if (action === 'resume') {
                const resumed = await resumePendingJob();
                return resumed ? 'resumed' : 'nothing to resume';
            }

            const record = readPendingJob();
            return record
                ? `pending job ${record.jobId} for chat ${record.chatId}`
                : 'no active background job';
        },
        returns: 'background queue state',
        unnamedArgumentList: [
            SlashCommandArgument.fromProps({
                description: 'status, on, off, resume, or cancel',
                typeList: [ARGUMENT_TYPE.STRING],
                enumList: ['status', 'on', 'off', 'resume', 'cancel'],
                isRequired: false,
            }),
        ],
        helpString: 'Control the Background Generation Queue extension.',
    }));

    commandsRegistered = true;
}

function attachEventListeners() {
    const context = getContext();

    context.eventSource.on(context.eventTypes.GENERATION_STARTED, (type) => {
        generationState = {
            type,
            chatId: String(getContext().getCurrentChatId() || ''),
        };
    });

    context.eventSource.on(context.eventTypes.GENERATION_ENDED, () => {
        generationState = null;
    });

    context.eventSource.on(context.eventTypes.CHAT_CHANGED, () => {
        void resumePendingJob();
    });

    context.eventSource.on(context.eventTypes.APP_READY, () => {
        void resumePendingJob();
    });
}

jQuery(() => {
    getSettings();
    installFetchPatch();
    registerCommands();
    attachEventListeners();
    console.log('[BackgroundQueue] Extension loaded');
});
