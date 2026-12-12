import type { AbstractDataSchemaCompiler } from '../compiler/AbstractDataSchemaCompiler';

export abstract class AbstractExtension {
  protected constructor(
    protected readonly cubeFactory: any,
    protected readonly compiler: AbstractDataSchemaCompiler,
    protected readonly cubes: any[],
  ) {
  }

  protected addCubeDefinition(name: string, cube: any) {
    this.cubes.push(Object.assign({}, cube, { name }));
  }
}
