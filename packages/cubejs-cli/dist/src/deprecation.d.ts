export declare const NEW_CLI_DOCS_URL = "https://docs.cube.dev/reference/cli";
export declare const NEW_CLI_INSTALL_SH = "curl -fsSL https://raw.githubusercontent.com/cube-js/cube/master/install-cli.sh | sh";
export declare const NEW_CLI_INSTALL_PS = "irm https://raw.githubusercontent.com/cube-js/cube/master/install-cli.ps1 | iex";
export declare const COMMAND_REPLACEMENTS: ReadonlyMap<string, string>;
export declare const isDeprecationWarningDisabled: (env?: NodeJS.ProcessEnv) => boolean;
export declare const deprecationMessage: (command?: string) => string[];
export declare const shouldDisplayDeprecationWarning: (argv: string[]) => boolean;
export declare const displayDeprecationWarning: (argv?: string[]) => void;
//# sourceMappingURL=deprecation.d.ts.map