"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.displayDeprecationWarning = exports.shouldDisplayDeprecationWarning = exports.deprecationMessage = exports.isDeprecationWarningDisabled = exports.COMMAND_REPLACEMENTS = exports.NEW_CLI_INSTALL_PS = exports.NEW_CLI_INSTALL_SH = exports.NEW_CLI_DOCS_URL = void 0;
exports.NEW_CLI_DOCS_URL = 'https://docs.cube.dev/reference/cli';
exports.NEW_CLI_INSTALL_SH = 'curl -fsSL https://raw.githubusercontent.com/cube-js/cube/master/install-cli.sh | sh';
exports.NEW_CLI_INSTALL_PS = 'irm https://raw.githubusercontent.com/cube-js/cube/master/install-cli.ps1 | iex';
// Legacy commands that have a direct counterpart in the new `cube` CLI.
exports.COMMAND_REPLACEMENTS = new Map([
    ['auth', 'cube login'],
    ['deploy', 'cube deploy <deployment-id>'],
]);
const isDeprecationWarningDisabled = (env = process.env) => {
    const value = (env.CUBEJS_CLI_NO_DEPRECATION_WARNING || '').trim().toLowerCase();
    return value !== '' && value !== 'false' && value !== '0';
};
exports.isDeprecationWarningDisabled = isDeprecationWarningDisabled;
const deprecationMessage = (command) => {
    const lines = [
        'Deprecation warning. The `cubejs` CLI (npm package `cubejs-cli`) is deprecated and will stop receiving updates.',
        'Please switch to the new native Cube CLI (`cube`):',
        `  Linux / macOS:        ${exports.NEW_CLI_INSTALL_SH}`,
        `  Windows (PowerShell): ${exports.NEW_CLI_INSTALL_PS}`,
    ];
    const replacement = command && exports.COMMAND_REPLACEMENTS.get(command);
    if (replacement) {
        lines.push(`Instead of \`cubejs ${command}\`, use \`${replacement}\`.`);
    }
    lines.push(`Learn more: ${exports.NEW_CLI_DOCS_URL}`);
    lines.push('Set CUBEJS_CLI_NO_DEPRECATION_WARNING=true to hide this message.');
    return lines;
};
exports.deprecationMessage = deprecationMessage;
const HELP_FLAGS = new Set(['--help', '-h']);
const commandFrom = (argv) => (argv[0] && !argv[0].startsWith('-') ? argv[0] : undefined);
// `server` is the Docker image entrypoint (`CMD ["cubejs", "server"]`) and
// `--version` output gets parsed by scripts, so both stay silent, like every
// run that has no `cube` counterpart.
const shouldDisplayDeprecationWarning = (argv) => !argv.length ||
    HELP_FLAGS.has(argv[0]) ||
    exports.COMMAND_REPLACEMENTS.has(commandFrom(argv) ?? '');
exports.shouldDisplayDeprecationWarning = shouldDisplayDeprecationWarning;
// Printed to stderr so the command's own stdout (e.g. `cubejs deploy`)
// stays intact for scripts that consume it.
const displayDeprecationWarning = (argv = process.argv.slice(2)) => {
    if ((0, exports.isDeprecationWarningDisabled)() || !(0, exports.shouldDisplayDeprecationWarning)(argv)) {
        return;
    }
    console.error('');
    (0, exports.deprecationMessage)(commandFrom(argv)).forEach((line) => console.error(line));
    console.error('');
};
exports.displayDeprecationWarning = displayDeprecationWarning;
//# sourceMappingURL=deprecation.js.map