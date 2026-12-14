"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const deprecation_1 = require("../src/deprecation");
describe('deprecation', () => {
    test('routes users to the new Cube CLI', () => {
        const message = (0, deprecation_1.deprecationMessage)().join('\n');
        expect(message).toContain('deprecated');
        expect(message).toContain('install-cli.sh');
        expect(message).toContain('install-cli.ps1');
        expect(message).toContain('https://docs.cube.dev/reference/cli');
    });
    test('suggests a replacement for commands that have one', () => {
        expect((0, deprecation_1.deprecationMessage)('deploy').join('\n')).toContain('cube deploy <deployment-id>');
        expect((0, deprecation_1.deprecationMessage)('auth').join('\n')).toContain('cube login');
        expect((0, deprecation_1.deprecationMessage)('create').join('\n')).not.toContain('Instead of');
        expect((0, deprecation_1.deprecationMessage)('toString').join('\n')).not.toContain('Instead of');
    });
    test('only warns for commands replaced by the new CLI', () => {
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)([])).toBe(true);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['--help'])).toBe(true);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['-h'])).toBe(true);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['deploy'])).toBe(true);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['auth', 'token'])).toBe(true);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['--version'])).toBe(false);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['-V'])).toBe(false);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['server'])).toBe(false);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['create'])).toBe(false);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['token'])).toBe(false);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['toString'])).toBe(false);
        expect((0, deprecation_1.shouldDisplayDeprecationWarning)(['constructor'])).toBe(false);
    });
    test('can be disabled via env', () => {
        expect((0, deprecation_1.isDeprecationWarningDisabled)({})).toBe(false);
        expect((0, deprecation_1.isDeprecationWarningDisabled)({ CUBEJS_CLI_NO_DEPRECATION_WARNING: 'false' })).toBe(false);
        expect((0, deprecation_1.isDeprecationWarningDisabled)({ CUBEJS_CLI_NO_DEPRECATION_WARNING: 'true' })).toBe(true);
        expect((0, deprecation_1.isDeprecationWarningDisabled)({ CUBEJS_CLI_NO_DEPRECATION_WARNING: '1' })).toBe(true);
        expect((0, deprecation_1.isDeprecationWarningDisabled)({ CUBEJS_CLI_NO_DEPRECATION_WARNING: 'False' })).toBe(false);
        expect((0, deprecation_1.isDeprecationWarningDisabled)({ CUBEJS_CLI_NO_DEPRECATION_WARNING: '0 ' })).toBe(false);
    });
    describe('displayDeprecationWarning', () => {
        let errorSpy;
        let logSpy;
        const originalEnv = process.env.CUBEJS_CLI_NO_DEPRECATION_WARNING;
        beforeEach(() => {
            delete process.env.CUBEJS_CLI_NO_DEPRECATION_WARNING;
            errorSpy = jest.spyOn(console, 'error').mockImplementation(() => undefined);
            logSpy = jest.spyOn(console, 'log').mockImplementation(() => undefined);
        });
        afterEach(() => {
            errorSpy.mockRestore();
            logSpy.mockRestore();
            if (originalEnv === undefined) {
                delete process.env.CUBEJS_CLI_NO_DEPRECATION_WARNING;
            }
            else {
                process.env.CUBEJS_CLI_NO_DEPRECATION_WARNING = originalEnv;
            }
        });
        const printed = () => errorSpy.mock.calls.map((args) => args.join(' ')).join('\n');
        test('prints to stderr only, with the replacement for the command', () => {
            (0, deprecation_1.displayDeprecationWarning)(['deploy', '--directory', '.']);
            expect(printed()).toContain('cube deploy <deployment-id>');
            expect(logSpy).not.toHaveBeenCalled();
        });
        test('prints for bare invocation and --help', () => {
            (0, deprecation_1.displayDeprecationWarning)([]);
            (0, deprecation_1.displayDeprecationWarning)(['--help']);
            expect(printed()).toContain('deprecated');
            expect(printed()).not.toContain('Instead of');
        });
        test('stays silent for commands without a replacement', () => {
            (0, deprecation_1.displayDeprecationWarning)(['server']);
            (0, deprecation_1.displayDeprecationWarning)(['token', '-p', 'deploy=1']);
            (0, deprecation_1.displayDeprecationWarning)(['--version']);
            expect(errorSpy).not.toHaveBeenCalled();
            expect(logSpy).not.toHaveBeenCalled();
        });
        test('stays silent when disabled via env', () => {
            process.env.CUBEJS_CLI_NO_DEPRECATION_WARNING = 'true';
            (0, deprecation_1.displayDeprecationWarning)(['deploy']);
            expect(errorSpy).not.toHaveBeenCalled();
        });
    });
});
//# sourceMappingURL=deprecation.test.js.map