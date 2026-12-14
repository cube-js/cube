import { Config } from '@cubejs-backend/cloud';
export declare class ConfigCli extends Config {
    deployAuth(url?: string): Promise<{
        [organizationUrl: string]: {
            auth: string;
        };
    }>;
    deployAuthForCurrentDir(): Promise<{
        url: any;
        deploymentId: any;
        auth: string;
    }>;
}
//# sourceMappingURL=config.d.ts.map