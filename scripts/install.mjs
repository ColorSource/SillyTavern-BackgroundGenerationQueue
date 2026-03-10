import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, '..');
const pluginName = 'background-generation-queue';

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

async function exists(targetPath) {
    try {
        await fs.access(targetPath);
        return true;
    } catch {
        return false;
    }
}

async function validateSillyTavernRoot(stPath) {
    const requiredPaths = [
        'server.js',
        path.join('src', 'plugin-loader.js'),
        path.join('public', 'scripts', 'extensions.js'),
    ];

    for (const relativePath of requiredPaths) {
        const absolutePath = path.join(stPath, relativePath);
        if (!(await exists(absolutePath))) {
            throw new Error(`Not a SillyTavern root: missing ${relativePath}`);
        }
    }
}

async function copyFresh(source, destination) {
    await fs.rm(destination, { recursive: true, force: true });
    await fs.mkdir(path.dirname(destination), { recursive: true });
    await fs.cp(source, destination, { recursive: true });
}

async function copyFile(source, destination) {
    await fs.mkdir(path.dirname(destination), { recursive: true });
    await fs.copyFile(source, destination);
}

async function main() {
    const { stPath } = parseArgs(process.argv);

    if (!stPath) {
        throw new Error('Usage: node scripts/install.mjs --st "/path/to/SillyTavern"');
    }

    const resolvedStPath = path.resolve(stPath);
    await validateSillyTavernRoot(resolvedStPath);

    const pluginSource = path.join(repoRoot, 'server-plugin');
    const pluginDestination = path.join(resolvedStPath, 'plugins', pluginName);
    const extensionDestination = path.join(resolvedStPath, 'public', 'scripts', 'extensions', 'third-party', pluginName);

    await copyFresh(pluginSource, pluginDestination);
    await fs.rm(extensionDestination, { recursive: true, force: true });
    await copyFile(path.join(repoRoot, 'manifest.json'), path.join(extensionDestination, 'manifest.json'));
    await copyFile(path.join(repoRoot, 'index.js'), path.join(extensionDestination, 'index.js'));
    await copyFresh(path.join(repoRoot, 'extension'), path.join(extensionDestination, 'extension'));

    console.log(`Installed server plugin to: ${pluginDestination}`);
    console.log(`Installed UI extension to: ${extensionDestination}`);
    console.log('Make sure enableServerPlugins: true is set in config.yaml, then restart SillyTavern.');
}

main().catch((error) => {
    console.error(error.message || error);
    process.exitCode = 1;
});
