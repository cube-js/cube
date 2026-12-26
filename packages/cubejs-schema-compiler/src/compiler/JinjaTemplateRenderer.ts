import { getEnv } from '@cubejs-backend/shared';
import type { FileContent } from '@cubejs-backend/shared';
import type { JinjaEngine, NativeInstance, PythonCtx } from '@cubejs-backend/native';

import type { CompileContext } from './AbstractDataSchemaCompiler';

export class JinjaTemplateRenderer {
  protected jinjaEngine: JinjaEngine | null = null;

  public constructor(
    protected readonly nativeInstance: NativeInstance,
  ) {
  }

  public free() {
    this.jinjaEngine = null;
  }

  public getJinjaEngine(): JinjaEngine {
    if (this.jinjaEngine) {
      return this.jinjaEngine;
    }

    throw new Error('Jinja engine was not initialized');
  }

  public initFromPythonContext(ctx: PythonCtx) {
    this.jinjaEngine = this.nativeInstance.newJinjaEngine({
      debugInfo: getEnv('devMode'),
      filters: ctx.filters,
      workers: 1,
    });
  }

  public async renderTemplate(file: FileContent, compileContext: CompileContext, pythonContext: PythonCtx): Promise<FileContent> {
    return {
      fileName: file.fileName,
      content: await this.getJinjaEngine().renderTemplate(file.fileName, compileContext, {
        ...pythonContext.functions,
        ...pythonContext.variables
      }),
    };
  }
}
