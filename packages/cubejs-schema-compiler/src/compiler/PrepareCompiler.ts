import { getEnv, SchemaFileRepository } from '@cubejs-backend/shared';
import { NativeInstance } from '@cubejs-backend/native';
import { v4 as uuidv4 } from 'uuid';
import { LRUCache } from 'lru-cache';
import vm from 'vm';

import { CubeValidator } from './CubeValidator';
import type { AbstractDataSchemaCompiler, DataSchemaCompilerOptions } from './AbstractDataSchemaCompiler';
import { NativeDataSchemaCompiler } from './NativeDataSchemaCompiler';
import { DrillQueryEvaluator } from './DrillQueryEvaluator';
import { Funnels, RefreshKeys, Reflection } from '../extensions';
import { CubeSymbols } from './CubeSymbols';
import { CubeDictionary } from './CubeDictionary';
import { CubeEvaluator } from './CubeEvaluator';
import { ContextEvaluator } from './ContextEvaluator';
import { ViewGroupEvaluator } from './ViewGroupEvaluator';
import { JoinGraph } from './JoinGraph';
import { CubeToMetaTransformer } from './CubeToMetaTransformer';
import { CompilerCache } from './CompilerCache';
import { JinjaTemplateRenderer } from './JinjaTemplateRenderer';
import { ViewCompilationGate } from './ViewCompilationGate';
import type { ErrorReporter } from './ErrorReporter';
import type { BaseQuery, BaseQueryOptions } from '../adapter/BaseQuery';

export type PrepareCompilerOptions = {
  nativeInstance?: NativeInstance,
  allowNodeRequire?: boolean;
  allowJsDuplicatePropsInSchema?: boolean;
  maxQueryCacheSize?: number;
  maxQueryCacheAge?: number;
  compileContext?: any;
  standalone?: boolean;
  headCommitId?: string;
  adapter?: string;
  compiledScriptCache?: LRUCache<string, vm.Script>;
  compiledYamlCache?: LRUCache<string, string>;
  compiledJinjaCache?: LRUCache<string, string>;
  /**
   * Shared VM realm and string interning together. Defaults to CUBEJS_COMPILER_MULTI_TENANT_SHARING.
   */
  multiTenantSharing?: boolean;
  // Per-feature overrides of multiTenantSharing, for tests
  sharedVmContext?: boolean;
  internStrings?: boolean;
};

export interface CompilerInterface {
  compile: (cubes: any[], errorReporter: ErrorReporter) => void;
}

export type CompilersParts = {
  compiler: AbstractDataSchemaCompiler;
  metaTransformer: CubeToMetaTransformer;
  cubeEvaluator: CubeEvaluator;
  contextEvaluator: ContextEvaluator;
  viewGroupEvaluator: ViewGroupEvaluator;
  joinGraph: JoinGraph;
  compilerCache: CompilerCache;
  headCommitId?: string;
  compilerId: string;
};

export type DialectClass<T extends BaseQuery = BaseQuery> = new (compilers: Compilers, options: BaseQueryOptions) => T;

export class Compilers {
  public readonly compiler: AbstractDataSchemaCompiler;

  public readonly metaTransformer: CubeToMetaTransformer;

  public readonly cubeEvaluator: CubeEvaluator;

  public readonly contextEvaluator: ContextEvaluator;

  public readonly viewGroupEvaluator: ViewGroupEvaluator;

  public readonly joinGraph: JoinGraph;

  public readonly compilerCache: CompilerCache;

  public readonly headCommitId?: string;

  public readonly compilerId: string;

  public constructor(parts: CompilersParts) {
    this.compiler = parts.compiler;
    this.metaTransformer = parts.metaTransformer;
    this.cubeEvaluator = parts.cubeEvaluator;
    this.contextEvaluator = parts.contextEvaluator;
    this.viewGroupEvaluator = parts.viewGroupEvaluator;
    this.joinGraph = parts.joinGraph;
    this.compilerCache = parts.compilerCache;
    this.headCommitId = parts.headCommitId;
    this.compilerId = parts.compilerId;
  }

  public async compile(): Promise<void> {
    await this.compiler.compile();
  }

  public createQuery<C extends DialectClass>(QueryClass: C, options: BaseQueryOptions): InstanceType<C> {
    return new QueryClass(this, options) as InstanceType<C>;
  }
}

const createDataSchemaCompiler = (repo: SchemaFileRepository, options: DataSchemaCompilerOptions): AbstractDataSchemaCompiler => {
  if (getEnv('transpilationNative')) {
    return new NativeDataSchemaCompiler(repo, options);
  }

  // Required on demand: it imports Babel and workerpool, which the native path must not load
  // eslint-disable-next-line global-require,@typescript-eslint/no-require-imports
  const { PlainDataSchemaCompiler } = require('./PlainDataSchemaCompiler') as typeof import('./PlainDataSchemaCompiler');

  return new PlainDataSchemaCompiler(repo, options);
};

export const prepareCompiler = (repo: SchemaFileRepository, options: PrepareCompilerOptions = {}): Compilers => {
  const nativeInstance = options.nativeInstance || new NativeInstance();
  const multiTenantSharing = options.multiTenantSharing ?? getEnv('compilerMultiTenantSharing');
  const internStrings = options.internStrings ?? multiTenantSharing;
  const cubeDictionary = new CubeDictionary();
  const cubeSymbols = new CubeSymbols();
  const viewCompiler = new CubeSymbols(true);
  const viewCompilationGate = new ViewCompilationGate();
  const cubeValidator = new CubeValidator(cubeSymbols);
  const cubeEvaluator = new CubeEvaluator(cubeValidator, { internStrings });
  const contextEvaluator = new ContextEvaluator(cubeEvaluator);
  const viewGroupEvaluator = new ViewGroupEvaluator(cubeEvaluator, cubeValidator);
  const joinGraph = new JoinGraph(cubeValidator, cubeEvaluator);
  const drillQueryEvaluator = new DrillQueryEvaluator(cubeValidator, cubeEvaluator, joinGraph);
  const metaTransformer = new CubeToMetaTransformer(
    cubeValidator,
    cubeEvaluator,
    contextEvaluator,
    viewGroupEvaluator,
    joinGraph,
    { internStrings },
    drillQueryEvaluator,
  );
  const { maxQueryCacheSize, maxQueryCacheAge } = options;
  const compilerCache = new CompilerCache({ maxQueryCacheSize, maxQueryCacheAge });
  const jinjaRenderer = new JinjaTemplateRenderer(nativeInstance);

  const compiledScriptCache = options.compiledScriptCache || new LRUCache<string, vm.Script>({ max: 250 });
  const compiledYamlCache = options.compiledYamlCache || new LRUCache<string, string>({ max: 250 });
  const compiledJinjaCache = options.compiledJinjaCache || new LRUCache<string, string>({ max: 250 });

  const compilerId = uuidv4();

  const compiler = createDataSchemaCompiler(repo, {
    cubeNameCompilers: [cubeDictionary],
    preTranspileCubeCompilers: [cubeSymbols, cubeValidator],
    viewCompilationGate,
    compiledScriptCache,
    compiledYamlCache,
    compiledJinjaCache,
    viewCompilers: [viewCompiler],
    cubeCompilers: [cubeEvaluator, joinGraph, drillQueryEvaluator],
    contextCompilers: [contextEvaluator],
    viewGroupCompilers: [viewGroupEvaluator],
    metaCompilers: [metaTransformer],
    cubeFactory: cubeSymbols.createCube.bind(cubeSymbols),
    compilerCache,
    cubeDictionary,
    cubeOnlySymbols: cubeSymbols,
    cubeAndViewSymbols: viewCompiler,
    extensions: {
      Funnels,
      RefreshKeys,
      Reflection
    },
    compileContext: options.compileContext,
    standalone: options.standalone,
    nativeInstance,
    jinjaRenderer,
    compilerId,
    modelContextOptions: () => ({ accessPolicies: cubeEvaluator.nativeAccessPolicies() }),
    ...options,
    sharedVmContext: options.sharedVmContext ?? multiTenantSharing,
  });

  return new Compilers({
    compiler,
    metaTransformer,
    cubeEvaluator,
    contextEvaluator,
    viewGroupEvaluator,
    joinGraph,
    compilerCache,
    headCommitId: options.headCommitId,
    compilerId,
  });
};

export const compile = async (repo: SchemaFileRepository, options?: PrepareCompilerOptions): Promise<Compilers> => {
  const compilers = prepareCompiler(repo, options);
  await compilers.compile();
  return compilers;
};
