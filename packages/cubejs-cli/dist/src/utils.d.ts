import { BaseEvent } from '@cubejs-backend/shared';
import { SemVer } from 'semver';
export declare const executeCommand: (command: string, args: string[]) => Promise<void>;
export declare const writePackageJson: (json: any) => Promise<void>;
export declare const npmInstallDev: (dependencies: string[]) => Promise<void>;
export declare const displayWarning: (message: string) => void;
export declare function loadCliManifest(): any;
export declare function event(opts: BaseEvent): Promise<void>;
export declare const displayError: (text: string | string[], options?: {}) => Promise<never>;
export declare const logStage: (stage: string, eventName: string, props?: Record<string, any>) => Promise<void>;
export declare function findMaxVersion(versions: string[]): SemVer;
//# sourceMappingURL=utils.d.ts.map