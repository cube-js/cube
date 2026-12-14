export type TemplateFileContext = {
    dbType: string;
    apiSecret: string;
    dockerVersion: string;
    driverEnvVariables?: string[];
};
export type Template = {
    scripts: Record<string, string>;
    files: Record<string, (ctx: TemplateFileContext) => string>;
};
declare const templates: Record<string, Template>;
export default templates;
//# sourceMappingURL=templates.d.ts.map