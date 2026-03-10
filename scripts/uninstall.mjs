import fs from 'node:fs/promises';
import path from 'node:path';

function parseArgs(argv) {
    const args = argv.slice(2);
    const result = {
        stPath: '',
    };

    for (let index = 0; index < args.length; index++) {
        const arg = args[index];

        if (arg === '--st') {
            result.stPath = args[index + 1] || '';
            index++;
            continue;
        }

        if (!result.stPath) {
            result.stPath = arg;
        }
    }

    return result;
}

async function main() {
    const { stPath } = parseArgs(process.argv);

    if (!stPath) {
        throw new Error('Usage: node scripts/uninstall.mjs --st "/path/to/SillyTavern"');
    }

    const resolvedStPath = path.resolve(stPath);
    const pluginName = 'background-generation-queue';
    const pluginDestination = path.join(resolvedStPath, 'plugins', pluginName);
    const extensionDestination = path.join(resolvedStPath, 'public', 'scripts', 'extensions', 'third-party', pluginName);

    await fs.rm(pluginDestination, { recursive: true, force: true });
    await fs.rm(extensionDestination, { recursive: true, force: true });

    console.log(`Removed: ${pluginDestination}`);
    console.log(`Removed: ${extensionDestination}`);
}

main().catch((error) => {
    console.error(error.message || error);
    process.exitCode = 1;
});
