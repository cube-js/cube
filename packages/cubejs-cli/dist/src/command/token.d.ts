import type { CommanderStatic } from 'commander';
export declare const defaultExpiry = "30 days";
type TokenOptions = {
    expiry?: string;
    secret?: string;
    expiresIn?: string;
    payload: string[];
    userContext: string[];
};
export declare const token: (options: TokenOptions) => Promise<string>;
export declare const collect: (val: any, memo: any) => any[];
export declare function configureTokenCommand(program: CommanderStatic): void;
export {};
//# sourceMappingURL=token.d.ts.map