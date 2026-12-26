import Joi from 'joi';

import { CubeValidator, describeModelSchemas, functionFieldsPatterns } from '../../src/compiler/CubeValidator';
import {
  CubeRefreshKey,
  CubeSymbols,
  PreAggregationDefinitionOriginalSql
} from '../../src/compiler/CubeSymbols';
import { ErrorReporter } from '../../src/compiler/ErrorReporter';
import { CompileError } from '../../src/compiler/CompileError';
import { prepareCompiler } from './PrepareCompiler';

describe('Cube Validation', () => {
  class ConsoleErrorReporter extends ErrorReporter {
    public error(message: any, _e: any) {
      console.log(message);
    }
  }

  it('transpiledFieldsPatterns', async () => {
    const transpiledFieldsPatterns = functionFieldsPatterns()
      .filter((p) => p.indexOf('extends') < 0 && p.indexOf('allDefinitions') < 0)
      .map((p) => {
        p = p.replace(/\./g, '\\.').replace(/\*/g, '[_a-zA-Z][_a-zA-Z0-9]*');
        return RegExp(`^${p}$`);
      });
    transpiledFieldsPatterns.push(/^contextMembers$/);
    transpiledFieldsPatterns.push(/\.sql$/);

    console.log('CubePropContextTranspiler.transpiledFieldsPatterns =', transpiledFieldsPatterns);
  });

  it('describeModelSchemas returns plain JSON for cubes, views and view groups', () => {
    const described = describeModelSchemas();

    // The manifest is written as JSON, so nothing may be lost in a round trip.
    expect(JSON.parse(JSON.stringify(described))).toEqual(described);
    expect(described.cube.keys).toHaveProperty('dimensions');
    expect(described.cube.keys).toHaveProperty('preAggregations');
    expect(described.view.keys).toHaveProperty('cubes');
    expect(described.view.keys).toHaveProperty('folders');
    expect(described.viewGroup.keys).toHaveProperty('includes');
  });

  it('cube all ways - correct', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => 'SELECT * FROM public.Users',
      public: true,
      measures: {
        min: {
          public: true,
          sql: () => 'amount',
          type: 'min'
        },
        max: {
          // old way
          shown: true,
          sql: () => 'amount',
          type: 'max'
        },
      },
      dimensions: {
        createdAt: {
          public: true,
          sql: () => 'created_at',
          type: 'time'
        },
        pkey: {
          // old way
          shown: true,
          sql: () => 'id',
          type: 'number',
          primaryKey: true
        },
      },
      segments: {
        firstSegment: {
          public: false,
          sql: () => 'test',
        },
        secondSegment: {
          shown: false,
          sql: () => 'test',
        }
      },
      fileName: 'fileName',
    };

    const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
    expect(validationResult.error).toBeFalsy();
  });

  it('cube defined with sql - correct', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => 'SELECT * FROM public.Users',
      fileName: 'fileName',
    };

    const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());

    expect(validationResult.error).toBeFalsy();
  });

  it('cube defined with sqlTable - correct', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sqlTable: () => 'public.Users',
      fileName: 'fileName',
    };

    const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
    expect(validationResult.error).toBeFalsy();
  });

  it('cube defined with sql and sqlTable - fail', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => 'SELECT * FROM public.Users',
      sqlTable: () => 'public.Users',
      fileName: 'fileName',
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('You must use either sql or sqlTable within a model, but not both');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('view defined by includes - correct', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      // it's a hidden field which we use internally
      isView: true,
      fileName: 'fileName',
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
      }
    } as any);

    expect(validationResult.error).toBeFalsy();
  });

  it('view with incorrect included member with alias', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      // it's a hidden field which we use internally
      isView: true,
      fileName: 'fileName',
      cubes: [
        {
          joinPath: () => '',
          prefix: false,
          includes: [
            'member-by-name',
            {
              name: 'member-by-alias',
              alias: 'incorrect Alias'
            }
          ]
        }
      ]
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('view with overridden included members properties', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      // it's a hidden field which we use internally
      isView: true,
      fileName: 'fileName',
      cubes: [
        {
          joinPath: () => '',
          prefix: false,
          includes: [
            'member_by_name',
            {
              name: 'member_by_alias',
              alias: 'correct_alias'
            },
            {
              name: 'member_by_alias_with_overrides',
              title: 'Overridden title',
              description: 'Overridden description',
              format: 'percent',
              meta: {
                f1: 'Overridden 1',
                f2: 'Overridden 2',
              },
            }
          ]
        }
      ]
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
      }
    } as any);

    expect(validationResult.error).toBeFalsy();
  });

  describe('view default value filters', () => {
    const silentReporter = new ConsoleErrorReporter();

    it('view with default value filter - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'orders_view',
        isView: true,
        fileName: 'fileName',
        defaultFilters: [
          {
            member: () => 'currency',
            operator: 'equals',
            values: () => ['USD'],
          },
        ],
      };

      const validationResult = cubeValidator.validate(cube, silentReporter);

      expect(validationResult.error).toBeFalsy();
    });

    it('view with default value filter and unless - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'orders_view',
        isView: true,
        fileName: 'fileName',
        defaultFilters: [
          {
            member: () => 'currency',
            operator: 'equals',
            values: () => ['USD'],
            unless: () => ['currency'],
          },
        ],
      };

      const validationResult = cubeValidator.validate(cube, silentReporter);

      expect(validationResult.error).toBeFalsy();
    });

    it('view filter with set operator does not require values - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'orders_view',
        isView: true,
        fileName: 'fileName',
        defaultFilters: [
          {
            member: () => 'currency',
            operator: 'set',
          },
        ],
      };

      const validationResult = cubeValidator.validate(cube, silentReporter);

      expect(validationResult.error).toBeFalsy();
    });

    it('view filter with missing required values - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'orders_view',
        isView: true,
        fileName: 'fileName',
        defaultFilters: [
          {
            member: () => 'currency',
            operator: 'equals',
          },
        ],
      };

      const validationResult = cubeValidator.validate(cube, silentReporter);

      expect(validationResult.error).toBeTruthy();
    });

    it('view filter with missing member - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'orders_view',
        isView: true,
        fileName: 'fileName',
        defaultFilters: [
          {
            operator: 'equals',
            values: () => ['USD'],
          },
        ],
      };

      const validationResult = cubeValidator.validate(cube, silentReporter);

      expect(validationResult.error).toBeTruthy();
    });

    it('view filter with invalid operator - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'orders_view',
        isView: true,
        fileName: 'fileName',
        defaultFilters: [
          {
            member: () => 'currency',
            operator: 'someInvalidOperator',
            values: () => ['USD'],
          },
        ],
      };

      const validationResult = cubeValidator.validate(cube, silentReporter);

      expect(validationResult.error).toBeTruthy();
    });

    it('regular cube with default value filter - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'orders',
        sql: () => 'SELECT * FROM orders',
        fileName: 'fileName',
        defaultFilters: [
          {
            member: () => 'currency',
            operator: 'equals',
            values: () => ['USD'],
          },
        ],
      };

      const validationResult = cubeValidator.validate(cube, silentReporter);

      expect(validationResult.error).toBeTruthy();
    });
  });

  it('refreshKey alternatives', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      refreshKey: {
        every: '12h',
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('(refreshKey.every = 12h)');
        expect(message).toContain('does not match regexp');
        expect(message).toContain('CronParser');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('refreshKey timezones', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      refreshKey: {
        every: '0 * * * *',
        timezone: 'AAA'
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('unknown timezone');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  describe('Measures', () => {
    it('measures alternatives', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          number: {
            type: 'suma'
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('must be one of [count, number,');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    describe('case with QUERY_CONTEXT conditions', () => {
      const contextCaseCube = (measure: Record<string, unknown>) => ({
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: { amount: measure },
      });

      const validate = (cube: Record<string, unknown>) => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const messages: string[] = [];
        const result = cubeValidator.validate(cube, {
          error: (message: any, _e: any) => {
            messages.push(message);
          }
        } as any);
        return { error: result.error, messages };
      };

      it('accepts when items with context and sql under multi_stage', async () => {
        const { error } = validate(contextCaseCube({
          multiStage: true,
          type: 'number',
          case: {
            when: [
              { context: () => true, sql: () => '' },
              { context: () => false, sql: () => '' },
            ],
            else: { sql: () => '' },
          },
        }));

        expect(error).toBeFalsy();
      });

      it('rejects a context case on a measure without multi_stage', async () => {
        const { error, messages } = validate(contextCaseCube({
          type: 'number',
          sql: () => '',
          case: {
            when: [{ context: () => true, sql: () => '' }],
            else: { sql: () => '' },
          },
        }));

        expect(error).toBeTruthy();
        expect(messages.join('\n')).toContain('(measures.amount.case');
      });

      it('rejects a when item that mixes value and context', async () => {
        const { error, messages } = validate(contextCaseCube({
          multiStage: true,
          type: 'number',
          case: {
            when: [{ value: 'EUR', context: () => true, sql: () => '' }],
            else: { sql: () => '' },
          },
        }));

        expect(error).toBeTruthy();
        expect(messages.join('\n')).toContain('(measures.amount.case');
      });

      it('requires else for a context case', async () => {
        const { error, messages } = validate(contextCaseCube({
          multiStage: true,
          type: 'number',
          case: {
            when: [{ context: () => true, sql: () => '' }],
          },
        }));

        expect(error).toBeTruthy();
        expect(messages.join('\n')).toContain('(measures.amount.case.else) is required');
      });

      it('requires context to be a function', async () => {
        const { error, messages } = validate(contextCaseCube({
          multiStage: true,
          type: 'number',
          case: {
            when: [{ context: 'QUERY_CONTEXT.has_dimension(CUBE.level9)', sql: () => '' }],
            else: { sql: () => '' },
          },
        }));

        expect(error).toBeTruthy();
        expect(messages.join('\n')).toContain('(measures.amount.case.when[0].context');
      });
    });

    it('2 timeShifts, 1 without timeDimension', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          measure_with_time_shift: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            timeShift: [
              {
                timeDimension: () => '',
                interval: '1 day',
                type: 'prior',
              },
              {
                interval: '1 day',
                type: 'prior',
              }
            ]
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('(measures.measure_with_time_shift.timeShift[1].timeDimension) is required');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('3 timeShifts', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          measure_with_time_shift: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            timeShift: [
              {
                timeDimension: () => '',
                interval: '1 day',
                type: 'prior',
              },
              {
                timeDimension: () => '',
                interval: '1 year',
                type: 'next',
              },
              {
                timeDimension: () => '',
                interval: '1 week',
                type: 'prior',
              }
            ]
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
        }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('1 timeShift without timeDimension', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          measure_with_time_shift: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            timeShift: [
              {
                interval: '1 day',
                type: 'prior',
              }
            ]
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
        }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('multi-stage filter — full directive accepted', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          measure_with_filter: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            filter: {
              mode: 'relative',
              exclude: () => [],
              include: [
                { member: 'cube.dim', operator: 'equals', values: ['x'] },
                { or: [
                  { member: 'cube.dim', operator: 'equals', values: ['y'] },
                  { member: 'cube.other', operator: 'set' },
                ] },
              ],
            }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
        }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('multi-stage filter — partial directives accepted', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          only_exclude: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            filter: { mode: 'fixed', exclude: () => [] }
          },
          only_include: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            filter: {
              include: [{ member: 'cube.dim', operator: 'equals', values: ['x'] }]
            }
          },
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
        }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('multi-stage filter — invalid mode rejected', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          bad_mode: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            filter: { mode: 'RELATIVE' }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('measures.bad_mode.filter.mode');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('multi-stage filter — include item without member/operator rejected', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          bad_include: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            filter: { include: [{}] }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('measures.bad_include.filter.include[0]');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('multi-stage filter — include with bad operator rejected', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          bad_op: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            filter: {
              include: [
                { member: 'cube.dim', operator: 'totallyNotAnOperator', values: ['x'] }
              ]
            }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('measures.bad_op.filter.include[0]');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('multi-stage filter — exclude and keepOnly are mutually exclusive', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          both_set: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            filter: {
              exclude: () => [],
              keepOnly: () => [],
            }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('exclude');
          expect(message).toContain('keepOnly');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('multi-stage filter — exclude must be a function', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          bad_exclude: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            filter: { exclude: ['some_dim'] }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('measures.bad_exclude.filter.exclude');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('multi-stage filter — accepted on multi-stage dimension', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        dimensions: {
          dim_with_filter: {
            multiStage: true,
            type: 'string',
            sql: () => '',
            filter: {
              mode: 'fixed',
              keepOnly: () => [],
              include: [{ member: 'cube.dim', operator: 'equals', values: ['x'] }],
            }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
        }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('multi-stage grain — full directive accepted', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          measure_with_grain: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            grain: {
              exclude: () => [],
              include: () => [],
            }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
        }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('multi-stage grain — partial directives accepted', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          only_exclude: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            grain: { exclude: () => [] }
          },
          only_keep_only: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            grain: { keepOnly: () => [] }
          },
          only_include: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            grain: { include: () => [] }
          },
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
        }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('multi-stage grain — exclude and keepOnly are mutually exclusive', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          both_set: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            grain: {
              exclude: () => [],
              keepOnly: () => [],
            }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('exclude');
          expect(message).toContain('keepOnly');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('multi-stage grain — exclude must be a function', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          bad_exclude: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            grain: { exclude: ['some_dim'] }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('measures.bad_exclude.grain.exclude');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('multi-stage grain — include must be a function', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        measures: {
          bad_include: {
            multiStage: true,
            type: 'sum',
            sql: () => '',
            grain: { include: ['some_dim'] }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('measures.bad_include.grain.include');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('multi-stage grain — rejected on multi-stage dimension', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => '',
        fileName: 'fileName',
        dimensions: {
          dim_with_grain: {
            multiStage: true,
            type: 'string',
            sql: () => '',
            grain: { include: () => [] }
          }
        }
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });
  });

  it('OriginalSqlSchema', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        eventsByType: {
          type: 'originalSql',
          partitionGranularity: 'day'
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('timeDimension) is required');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('RollUpJoinSchema', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        eventsByType: {
          type: 'rollupJoin',
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('granularity) is required');
        expect(message).toContain('rollups) is required');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('RollUpJoinSchema timeDimension', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        eventsByType: {
          type: 'rollupJoin',
          measures: () => '',
          dimensions: () => '',
          partitionGranularity: 'month',
          timeDimension: () => 'td',
          external: true,
          rollups: () => 0,
          refreshKey: {
            every: '10 minutes',
            updateWindow: '250 day',
            incremental: true
          },
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('granularity) is required');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('RollUpJoinSchema scheduledRefresh', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      fileName: 'filename',
      name: 'name',
      sql: () => '',
      preAggregations: {
        eventsByType: {
          type: 'rollupJoin',
          granularity: 'month',
          scheduledRefresh: true,
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('(preAggregations.eventsByType.scheduledRefresh = true) must be [false]');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('indexes alternatives', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        eventsByType: {
          type: 'originalSql',
          originalSql: () => '',
          indexes: {
            number: {
            }
          }
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('number.sql) is required');
        expect(message).toContain('number.columns) is required');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('preAggregations custom granularities', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        distinct: {
          type: 'rollup',
          measureReferences: () => '',
          dimensionReferences: () => '',
          partitionGranularity: 'month',
          granularity: 'custom_granularity_name',
          timeDimensionReference: () => '',
          external: true,
          refreshKey: {
            every: '10 minutes',
            updateWindow: '250 day',
            incremental: true
          },
        },
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (_message: any, _e: any) => {
        // this callback should not be invoked
        expect(true).toBeFalsy();
      }
    } as any);

    expect(validationResult.error).toBeFalsy();
  });

  it('preAggregations type unknown', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        eventsByType: {
          type: 'AAA',
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('must be');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('preAggregations deprecated fields', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        eventsByType: {
          rollupReferences: () => '',
          measures: () => '',
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        expect(message).toContain('are deprecated, please, use');
      }
    } as any);

    expect(validationResult.error).toBeTruthy();
  });

  it('No errors', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        eventsByType: {
          type: 'rollup',
          partitionGranularity: 'day',
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        // this callback should not be invoked
        expect(true).toBeFalsy();
      }
    } as any);

    expect(validationResult.error).toBeFalsy();
  });

  it('Partition with multi time dimensions', async () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const cube = {
      name: 'name',
      sql: () => '',
      fileName: 'fileName',
      preAggregations: {
        eventsByType: {
          type: 'rollup',
          timeDimensions: [
            {
              dimension: () => 'field1',
              granularity: 'day'
            },
            {
              dimension: () => 'field2',
              granularity: 'day'
            }
          ],
          partitionGranularity: 'day',
        }
      }
    };

    const validationResult = cubeValidator.validate(cube, {
      error: (message: any, _e: any) => {
        console.log(message);
        // this callback should not be invoked
        expect(true).toBeFalsy();
      }
    } as any);

    expect(validationResult.error).toBeFalsy();
  });

  test('cube - aliases test', async () => {
    const cubeA = {
      name: 'CubeA',
      sql_table: () => 'public.Users',
      public: true,
      refresh_key: {
        sql: () => 'SELECT MAX(created_at) FROM orders',
      },
      measures: {
        id: {
          sql: () => 'id',
          type: 'count',
          drill_members: () => ['pkey', 'createdAt'],
          rolling_window: {
            trailing: '1 month',
          }
        },
      },
      dimensions: {
        pkey: {
          shown: true,
          sql: () => 'id',
          type: 'number',
          subQuery: true,
          primary_key: true,
          propagate_filters_to_sub_query: true
        },
        createdAt: {
          sql: () => 'created',
          type: 'time',
        },
      },
      pre_aggregations: {
        main: {
          type: 'originalSql',
          time_dimension: () => 'createdAt',
          partition_granularity: 'day',
          refreshKey: {
            sql: () => 'SELECT MAX(created_at) FROM orders',
          } satisfies CubeRefreshKey,
        } satisfies PreAggregationDefinitionOriginalSql
      },
      data_source: 'default',
      rewrite_queries: true,
      sql_alias: 'myalias',
      fileName: 'fileName',
    };

    const cubeSymbols = new CubeSymbols();
    cubeSymbols.compile([cubeA], {
      // @ts-ignore
      inContext: () => false,
      error: (message, _e) => {
        console.log(message);
      }
    });

    const cubeValidator = new CubeValidator(cubeSymbols);
    const validationResult = cubeValidator.validate(cubeSymbols.getCubeDefinition('CubeA'), {
      inContext: () => false,
      error: (message: any, _e: any) => {
        console.log(message);
      }
    } as any);

    expect(validationResult.error).toBeFalsy();
  });

  describe('Custom dimension granularities: ', () => {
    const newCube = (granularities: Record<string, Record<string, unknown>>) => ({
      name: 'Orders',
      fileName: 'fileName',
      sql: () => 'select * from tbl',
      public: true,
      dimensions: {
        createdAt: {
          public: true,
          sql: () => 'created_at',
          type: 'time',
          granularities
        },
        status: {
          type: 'string',
          sql: () => 'status',
        }
      },
      measures: {
        count: {
          sql: () => 'count',
          type: 'count'
        }
      }
    });

    it('no granularity interval', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = newCube({
        half_year: {}
      });

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, e: any) => {
          console.log(message);
          expect(message).toContain('(dimensions.createdAt.granularities.half_year.interval) is required');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('granularity with aligned interval', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      {
        const cube = newCube({
          half_year: {
            interval: '10 years' // useless, but still valid
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '6 months',
            title: 'Half year intervals'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '1 day'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '6 hours'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '15 minutes'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '30 seconds'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }
    });

    it('granularity with aligned interval + offset', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      {
        const cube = newCube({
          half_year: {
            interval: '10 years', // useless, but still valid
            offset: '2 months 3 weeks 4 days',
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '6 months',
            offset: '4 weeks 5 days 6 hours',
            title: 'Half year intervals title'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '1 day',
            offset: '5 days 6 hours 7 minutes',
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '6 hours',
            offset: '5 days 6 hours 7 minutes 8 seconds',
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '15 minutes',
            offset: '1 hours 7 minutes 8 seconds',
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '30 seconds',
            offset: '8 seconds',
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }
    });

    it('granularity with unaligned interval', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());

      {
        const cube = newCube({
          half_year: {
            interval: '5 months',
          }
        });

        const validationResult = cubeValidator.validate(cube, {
          error: (message: any, _e: any) => {
            console.log(message);
            expect(message).toContain('"dimensions.createdAt" does not match any of the allowed types');
            expect(message).toContain('Arbitrary intervals cannot be used without origin point specified');
          }
        } as any);

        expect(validationResult.error).toBeTruthy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '3 quarters',
          }
        });

        const validationResult = cubeValidator.validate(cube, {
          error: (message: any, _e: any) => {
            console.log(message);
            expect(message).toContain('"dimensions.createdAt" does not match any of the allowed types');
            expect(message).toContain('Arbitrary intervals cannot be used without origin point specified');
          }
        } as any);

        expect(validationResult.error).toBeTruthy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '3 weeks',
          }
        });

        const validationResult = cubeValidator.validate(cube, {
          error: (message: any, _e: any) => {
            console.log(message);
            expect(message).toContain('"dimensions.createdAt" does not match any of the allowed types');
            expect(message).toContain('Arbitrary intervals cannot be used without origin point specified');
          }
        } as any);

        expect(validationResult.error).toBeTruthy();
      }

      // Offset doesn't matter in this case
      {
        const cube = newCube({
          half_year: {
            interval: '15 days',
            offset: '1 hours 7 minutes 8 seconds',
            title: 'Just title'
          }
        });

        const validationResult = cubeValidator.validate(cube, {
          error: (message: any, _e: any) => {
            console.log(message);
            expect(message).toContain('"dimensions.createdAt" does not match any of the allowed types');
          }
        } as any);

        expect(validationResult.error).toBeTruthy();
      }
    });

    it('granularity with invalid interval', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = newCube({
        half_year: {
          interval: 'invalid',
        }
      });

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('"dimensions.createdAt" does not match any of the allowed types');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('granularity with origin + invalid interval', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = newCube({
        half_year: {
          origin: '2024',
          interval: 'invalid',
        }
      });

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('"dimensions.createdAt" does not match any of the allowed types');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('granularity with invalid origin + interval', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = newCube({
        half_year: {
          origin: 'invalid',
          interval: '3 months',
        }
      });

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('"dimensions.createdAt" does not match any of the allowed types');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });

    it('granularity with origin + interval', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());

      {
        const cube = newCube({
          half_year: {
            interval: '10 years', // useless, but still valid
            origin: '2024',
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '10 months',
            origin: '2024-04',
            title: 'Someone loves number 10'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '2 quarters',
            origin: '2024-04',
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '15 day',
            origin: '2024-05-25',
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '8 hours',
            origin: '2024-09-20 10:00'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '15 minutes',
            origin: '2024-09-20 16:40'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '30 seconds',
            origin: '2024-09-20 16:40:33'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '2 months 30 seconds',
            origin: '2024-09-20T16:40:33.345'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }

      {
        const cube = newCube({
          half_year: {
            interval: '2 months 12 days 14 hours 30 seconds',
            origin: '2024-09-20T16:40:33.345Z'
          }
        });

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      }
    });
  });

  describe('Access Policy group/groups support:', () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());

    it('should allow group', () => {
      const cube = {
        name: 'TestCube',
        fileName: 'test.js',
        sql: () => 'SELECT * FROM test',
        accessPolicy: [{
          group: 'admin',
          rowLevel: { allowAll: true }
        }]
      };

      const result = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(result.error).toBeFalsy();
    });

    it('should allow groups as array', () => {
      const cube = {
        name: 'TestCube',
        fileName: 'test.js',
        sql: () => 'SELECT * FROM test',
        accessPolicy: [{
          groups: ['admin', 'user'],
          rowLevel: { allowAll: true }
        }]
      };

      const result = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(result.error).toBeFalsy();
    });

    it('should allow group: "*" syntax', () => {
      const cube = {
        name: 'TestCube',
        fileName: 'test.js',
        sql: () => 'SELECT * FROM test',
        accessPolicy: [{
          group: '*',
          rowLevel: { allowAll: true }
        }]
      };

      const result = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(result.error).toBeFalsy();
    });

    it('should reject group and groups together', () => {
      const cube = {
        name: 'TestCube',
        fileName: 'test.js',
        sql: () => 'SELECT * FROM test',
        accessPolicy: [{
          group: 'admin',
          groups: ['user'],
          rowLevel: { allowAll: true }
        }]
      };

      const result = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(result.error).toBeTruthy();
    });

    it('should reject access policy without group/groups', () => {
      const cube = {
        name: 'TestCube',
        fileName: 'test.js',
        sql: () => 'SELECT * FROM test',
        accessPolicy: [{
          rowLevel: { allowAll: true }
        }]
      };

      const result = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(result.error).toBeTruthy();
    });
  });

  describe('Access Policy memberLevel includes/excludes:', () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());

    const newCube = (memberLevel: any, rest: any = {}) => ({
      name: 'TestCube',
      fileName: 'test.js',
      sql: () => 'SELECT * FROM test',
      accessPolicy: [{
        group: 'admin',
        memberLevel,
        ...rest,
      }]
    });

    it('should allow memberLevel with includes', () => {
      const result = cubeValidator.validate(newCube({ includes: ['status'] }), new ConsoleErrorReporter());
      expect(result.error).toBeFalsy();
    });

    it('should allow memberLevel with an empty includes list', () => {
      const result = cubeValidator.validate(newCube({ includes: [] }), new ConsoleErrorReporter());
      expect(result.error).toBeFalsy();
    });

    it('should allow memberLevel with includes: "*"', () => {
      const result = cubeValidator.validate(newCube({ includes: '*' }), new ConsoleErrorReporter());
      expect(result.error).toBeFalsy();
    });

    it('should allow memberLevel with excludes', () => {
      const result = cubeValidator.validate(newCube({ excludes: ['ssn'] }), new ConsoleErrorReporter());
      expect(result.error).toBeFalsy();
    });

    it('should allow memberLevel with both includes and excludes', () => {
      const result = cubeValidator.validate(
        newCube({ includes: '*', excludes: ['ssn'] }),
        new ConsoleErrorReporter()
      );
      expect(result.error).toBeFalsy();
    });

    it('should reject an empty memberLevel', () => {
      const result = cubeValidator.validate(newCube({}), new ConsoleErrorReporter());
      expect(result.error).toBeTruthy();
      expect(result.error?.message).toContain('must define either includes or excludes');
    });

    // The motivating shape. The rule reads only memberLevel, so memberMasking is
    // inert here: this pins that the combination stays rejected, not the masking
    // no-op itself, which lives in applyRowLevelSecurity (server-core).
    it('should reject an empty memberLevel paired with memberMasking', () => {
      const result = cubeValidator.validate(
        newCube({}, { memberMasking: { includes: ['ssn'] } }),
        new ConsoleErrorReporter()
      );
      expect(result.error).toBeTruthy();
      expect(result.error?.message).toContain('must define either includes or excludes');
    });

    // The wording has to stay true for a policy with rowLevel filters, where a
    // granted member is still masked outside the granted rows.
    it('should point at excludes for members that must always be masked', () => {
      const result = cubeValidator.validate(newCube({}), new ConsoleErrorReporter());
      expect(result.error?.message).toContain('unmasked on every row the policy grants');
      expect(result.error?.message).toContain('must always be masked belongs in excludes');
    });

    // The message keeps Joi's label: errors are deduped by message text, so
    // without it two broken policies in one cube collapse into a single line
    // naming neither.
    it('should name each offending policy when several are empty', () => {
      const cube = {
        name: 'TestCube',
        fileName: 'test.js',
        sql: () => 'SELECT * FROM test',
        accessPolicy: [
          { group: 'admin', memberLevel: {} },
          { group: 'analyst', memberLevel: {} },
        ]
      };

      const result = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(result.error).toBeTruthy();
      expect(result.error?.message).toContain('accessPolicy[0].memberLevel');
      expect(result.error?.message).toContain('accessPolicy[1].memberLevel');
      expect(result.error?.message.match(/must define either includes or excludes/g)).toHaveLength(2);
    });

    it('should still allow a policy that omits memberLevel entirely', () => {
      const cube = {
        name: 'TestCube',
        fileName: 'test.js',
        sql: () => 'SELECT * FROM test',
        accessPolicy: [{
          group: 'admin',
          rowLevel: { allowAll: true }
        }]
      };

      const result = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(result.error).toBeFalsy();
    });
  });

  describe('Custom time format for time dimensions (strptime)', () => {
    it('time dimension with valid strptime format - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: '%Y-%m-%d'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('time dimension with complex strptime format - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: '%d/%m/%Y %H:%M:%S'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('time dimension with literal text in format - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: '%Y Year %m Month'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('time dimension with escaped percent - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: '%Y-%m-%d %%'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('time dimension with standard format - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: 'id'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('time dimension with invalid format (no specifiers) - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: 'invalid'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });

    it('time dimension with invalid specifier - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: '%Y-%K-%d'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });

    it('time dimension with incomplete specifier at end - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: '%Y-%m-%'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });

    it('time dimension with only escaped percent - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            format: '%%'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });

    it('non-time dimension with strptime format string - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          status: {
            sql: () => 'status',
            type: 'string',
            format: '%Y-%m-%d'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });
  });

  describe('Custom numeric format for measures (d3-format)', () => {
    it('measures with valid d3-format and standard formats - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        measures: {
          // .2f - fixed-point with 2 decimal places
          amount: {
            sql: () => 'amount',
            type: 'sum',
            format: '.2f'
          },
          // ,.0f - thousands separator, no decimals
          revenueGrouped: {
            sql: () => 'revenue',
            type: 'sum',
            format: ',.0f'
          },
          // $,.2f - currency symbol with grouping
          revenueCurrency: {
            sql: () => 'revenue',
            type: 'sum',
            format: '$,.2f'
          },
          // .0% - percentage format
          conversionRate: {
            sql: () => 'conversion_rate',
            type: 'avg',
            format: '.0%'
          },
          // .2s - SI prefix notation (e.g., 1.2k, 3.4M)
          bytes: {
            sql: () => 'bytes',
            type: 'sum',
            format: '.2s'
          },
          // +.2f - always show sign
          change: {
            sql: () => 'change',
            type: 'sum',
            format: '+.2f'
          },
          // 010d - zero-padded integer
          orderId: {
            type: 'count',
            format: '010d'
          },
          // .2~f - trim trailing zeros
          trimmed: {
            sql: () => 'amount',
            type: 'sum',
            format: '.2~f'
          },
          // Standard formats still work
          ratioPercent: {
            sql: () => 'ratio',
            type: 'avg',
            format: 'percent'
          },
          revenueCurrencyStandard: {
            sql: () => 'revenue',
            type: 'sum',
            format: 'currency'
          },
          countNumber: {
            type: 'count',
            format: 'number'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('measure with invalid format (unknown type character) - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        measures: {
          amount: {
            sql: () => 'amount',
            type: 'sum',
            format: '.2z' // 'z' is not a valid d3-format type
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });

    it('measure with invalid format (random string) - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        measures: {
          amount: {
            sql: () => 'amount',
            type: 'sum',
            format: 'invalid-format'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });
  });

  describe('Named numeric formats', () => {
    it('measures with valid named formats - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        measures: {
          num3: { sql: () => 'amount', type: 'sum', format: 'number_3' },
          pct1: { sql: () => 'ratio', type: 'avg', format: 'percent_1' },
          cur4: { sql: () => 'revenue', type: 'sum', format: 'currency_4' },
          dec5: { sql: () => 'amount', type: 'sum', format: 'decimal_5' },
          ab: { sql: () => 'bytes', type: 'sum', format: 'abbr' },
          ab2: { sql: () => 'bytes', type: 'sum', format: 'abbr_2' },
          acc: { sql: () => 'amount', type: 'sum', format: 'accounting' },
          acc0: { sql: () => 'amount', type: 'sum', format: 'accounting_0' },
          ident: { sql: () => 'order_id', type: 'count', format: 'id' },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('number dimensions with valid named formats - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          price: { sql: () => 'price', type: 'number', format: 'number_2' },
          discount: { sql: () => 'discount', type: 'number', format: 'percent_0' },
          total: { sql: () => 'total', type: 'number', format: 'currency_1' },
          pop: { sql: () => 'pop', type: 'number', format: 'abbr_3' },
          ab: { sql: () => 'ab', type: 'number', format: 'abbr' },
          bal: { sql: () => 'bal', type: 'number', format: 'accounting' },
          dec: { sql: () => 'dec', type: 'number', format: 'decimal_4' },
          dec2: { sql: () => 'dec2', type: 'number', format: 'decimal' },
          ident: { sql: () => 'ident', type: 'number', format: 'id' },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('string dimension with named numeric format - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          status: { sql: () => 'status', type: 'string', format: 'abbr_2' },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });
  });

  describe('Custom numeric format for number dimensions (d3-format)', () => {
    it('number dimensions with valid d3-format and standard formats - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          // d3-format specifiers
          price: {
            sql: () => 'price',
            type: 'number',
            format: '.2f'
          },
          quantity: {
            sql: () => 'quantity',
            type: 'number',
            format: ',.0f'
          },
          unitPrice: {
            sql: () => 'unit_price',
            type: 'number',
            format: '$,.2f'
          },
          // Standard dimension formats work for number type
          discount: {
            sql: () => 'discount',
            type: 'number',
            format: 'percent'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('number dimension with invalid format - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          price: {
            sql: () => 'price',
            type: 'number',
            format: 'invalid-format'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });

    it('string dimension with d3-format string - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          status: {
            sql: () => 'status',
            type: 'string',
            format: '.2f' // d3-format not allowed for string type
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeTruthy();
    });

    describe('Currency property', () => {
      it('measure with valid currency (lowercase input) - correct', async () => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const cube = {
          name: 'name',
          sql: () => 'SELECT * FROM public.Orders',
          measures: {
            amount: {
              sql: () => 'amount',
              type: 'sum',
              currency: 'usd'
            },
          },
          fileName: 'fileName',
        };

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      });

      it('measure with invalid currency (too long) - error', async () => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const cube = {
          name: 'name',
          sql: () => 'SELECT * FROM public.Orders',
          measures: {
            amount: {
              sql: () => 'amount',
              type: 'sum',
              currency: 'usdx'
            },
          },
          fileName: 'fileName',
        };

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeTruthy();
        expect(validationResult.error!.message).toContain(
          '"usdx" is not a valid currency code. Expected a valid 3-letter ISO 4217 code (e.g. USD, EUR)'
        );
      });

      it('measure with invalid currency (too short) - error', async () => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const cube = {
          name: 'name',
          sql: () => 'SELECT * FROM public.Orders',
          measures: {
            amount: {
              sql: () => 'amount',
              type: 'sum',
              currency: 'us'
            },
          },
          fileName: 'fileName',
        };

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeTruthy();
        expect(validationResult.error!.message).toContain(
          '"us" is not a valid currency code. Expected a valid 3-letter ISO 4217 code (e.g. USD, EUR)'
        );
      });

      it('measure with invalid currency (numeric) - error', async () => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const cube = {
          name: 'name',
          sql: () => 'SELECT * FROM public.Orders',
          measures: {
            amount: {
              sql: () => 'amount',
              type: 'sum',
              currency: '123'
            },
          },
          fileName: 'fileName',
        };

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeTruthy();
        expect(validationResult.error!.message).toContain(
          '"123" is not a valid currency code. Expected a valid 3-letter ISO 4217 code (e.g. USD, EUR)'
        );
      });

      it('number dimension with valid currency - correct', async () => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const cube = {
          name: 'name',
          sql: () => 'SELECT * FROM public.Orders',
          dimensions: {
            price: {
              sql: () => 'price',
              type: 'number',
              currency: 'eur'
            },
          },
          fileName: 'fileName',
        };

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      });

      it('non-number dimension with currency - error', async () => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const cube = {
          name: 'name',
          sql: () => 'SELECT * FROM public.Orders',
          dimensions: {
            status: {
              sql: () => 'status',
              type: 'string',
              currency: 'usd'
            },
          },
          fileName: 'fileName',
        };

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeTruthy();
        const nestedMessages = validationResult.error!.details[0]?.context?.details?.map((d: any) => d.message);
        expect(nestedMessages).toContain(
          '"currency" property can only be used with dimensions of type "number"'
        );
      });

      it('non-numeric measure with currency - error', async () => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const cube = {
          name: 'name',
          sql: () => 'SELECT * FROM public.Orders',
          measures: {
            label: {
              sql: () => 'label',
              type: 'string',
              currency: 'usd'
            },
          },
          fileName: 'fileName',
        };

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeTruthy();
        expect(validationResult.error!.message).toEqual(
          '"currency" property can only be used with numeric measures, actual type: string'
        );
      });

      it('measure with both format and currency - correct', async () => {
        const cubeValidator = new CubeValidator(new CubeSymbols());
        const cube = {
          name: 'name',
          sql: () => 'SELECT * FROM public.Orders',
          measures: {
            amount: {
              sql: () => 'amount',
              type: 'sum',
              format: 'currency',
              currency: 'gbp'
            },
          },
          fileName: 'fileName',
        };

        const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
        expect(validationResult.error).toBeFalsy();
      });
    });

    it('dimension with valid order asc - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          status: {
            sql: () => 'status',
            type: 'string',
            order: 'asc'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('dimension with valid order desc - correct', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          createdAt: {
            sql: () => 'created_at',
            type: 'time',
            order: 'desc'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, new ConsoleErrorReporter());
      expect(validationResult.error).toBeFalsy();
    });

    it('dimension with invalid order value - error', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'name',
        sql: () => 'SELECT * FROM public.Orders',
        dimensions: {
          status: {
            sql: () => 'status',
            type: 'string',
            order: 'invalid' // should only accept 'asc' or 'desc'
          },
        },
        fileName: 'fileName',
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (message: any, _e: any) => {
          console.log(message);
          expect(message).toContain('order');
        }
      } as any);

      expect(validationResult.error).toBeTruthy();
    });
  });

  describe('View joinPath validation - unique leaf nodes', () => {
    it('view with duplicate leaf nodes - should fail', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A.D.E.X', prefix: false, includes: ['*'] },
          { joinPath: () => 'A.F.X', prefix: false, includes: ['*'] }
        ]
      };

      let errorMessage = '';
      cubeValidator.validate(cube, {
        error: (message: any) => { errorMessage = message; }
      } as any);

      expect(errorMessage).toContain('Views can\'t define multiple join paths to the same cube');
      expect(errorMessage).toContain('View \'test_view\'');
      expect(errorMessage).toContain('has multiple paths to \'X\'');
      expect(errorMessage).toContain('within root \'A\'');
      expect(errorMessage).toContain('\'A.D.E.X\'');
      expect(errorMessage).toContain('\'A.F.X\'');
      expect(errorMessage).toContain('Use extends to create a child cube');
    });

    it('view with unique leaf nodes - should pass', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A', prefix: false, includes: ['*'] },
          { joinPath: () => 'A.D', prefix: false, includes: ['*'] },
          { joinPath: () => 'A.D.E.X', prefix: false, includes: ['*'] }
        ]
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (msg: any) => { throw new Error(`Unexpected error: ${msg}`); }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('view with conflict in one root only - should report only that root', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A.B.X', prefix: false, includes: ['*'] },
          { joinPath: () => 'A.C.X', prefix: false, includes: ['*'] },
          { joinPath: () => 'D.E.X', prefix: false, includes: ['*'] }
        ]
      };

      let errorMessage = '';
      cubeValidator.validate(cube, {
        error: (msg: any) => { errorMessage = msg; }
      } as any);

      expect(errorMessage).toContain('has multiple paths to \'X\'');
      expect(errorMessage).toContain('within root \'A\'');
      expect(errorMessage).toContain('\'A.B.X\'');
      expect(errorMessage).toContain('\'A.C.X\'');
      // D.E.X should NOT be in the error message as it's a different root
      expect(errorMessage).not.toContain('\'D.E.X\'');
    });

    it('view with multiple different conflicts in different roots - should report all', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A.B.X', prefix: false, includes: ['*'] },
          { joinPath: () => 'A.D.X', prefix: false, includes: ['*'] },
          { joinPath: () => 'C.E.Y', prefix: false, includes: ['*'] },
          { joinPath: () => 'C.F.Y', prefix: false, includes: ['*'] }
        ]
      };

      const errorMessages: string[] = [];
      cubeValidator.validate(cube, {
        error: (msg: any) => { errorMessages.push(msg); }
      } as any);

      const allErrors = errorMessages.join(' ');
      expect(allErrors).toContain('has multiple paths to \'X\'');
      expect(allErrors).toContain('has multiple paths to \'Y\'');
      expect(allErrors).toContain('within root \'A\'');
      expect(allErrors).toContain('within root \'C\'');
      expect(allErrors).toContain('\'A.B.X\'');
      expect(allErrors).toContain('\'A.D.X\'');
      expect(allErrors).toContain('\'C.E.Y\'');
      expect(allErrors).toContain('\'C.F.Y\'');
    });

    it('view with single-segment paths - should pass', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A', prefix: false, includes: ['*'] },
          { joinPath: () => 'B', prefix: false, includes: ['*'] },
          { joinPath: () => 'C', prefix: false, includes: ['*'] }
        ]
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (msg: any) => { throw new Error(`Unexpected error: ${msg}`); }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('view with cube in different roots - should pass', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A', prefix: false, includes: ['*'] },
          { joinPath: () => 'B.A', prefix: false, includes: ['*'] }
        ]
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (msg: any) => { throw new Error(`Unexpected error: ${msg}`); }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('view with same cube in middle of different root paths - should pass', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A.B.X', prefix: false, includes: ['*'] },
          { joinPath: () => 'C.B.Y', prefix: false, includes: ['*'] }
        ]
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (msg: any) => { throw new Error(`Unexpected error: ${msg}`); }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('view with complex transitive conflicts - multiple cubes with conflicts - should fail', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A.B.C', prefix: false, includes: ['*'] },
          { joinPath: () => 'A.D.C', prefix: false, includes: ['*'] }
        ]
      };

      let errorMessage = '';
      cubeValidator.validate(cube, {
        error: (msg: any) => { errorMessage = msg; }
      } as any);

      // All intermediate and leaf cubes that appear in multiple paths should be reported
      expect(errorMessage).toContain('has multiple paths to \'C\'');
      expect(errorMessage).toContain('within root \'A\'');
      expect(errorMessage).toContain('\'A.B.C\'');
      expect(errorMessage).toContain('\'A.D.C\'');
    });

    it('view with same cube at different depths in different roots - should pass', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A.B', prefix: false, includes: ['*'] },
          { joinPath: () => 'C.D.E.B', prefix: false, includes: ['*'] }
        ]
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (msg: any) => { throw new Error(`Unexpected error: ${msg}`); }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('view with no transitive conflicts - different cubes in paths - should pass', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A.B.C', prefix: false, includes: ['*'] },
          { joinPath: () => 'D.E.F', prefix: false, includes: ['*'] }
        ]
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (msg: any) => { throw new Error(`Unexpected error: ${msg}`); }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });

    it('view with same cube in different roots - should pass', async () => {
      const cubeValidator = new CubeValidator(new CubeSymbols());
      const cube = {
        name: 'test_view',
        isView: true,
        fileName: 'fileName',
        cubes: [
          { joinPath: () => 'A.B.C', prefix: false, includes: ['*'] },
          { joinPath: () => 'D.B.C', prefix: false, includes: ['*'] }
        ]
      };

      const validationResult = cubeValidator.validate(cube, {
        error: (msg: any) => { throw new Error(`Unexpected error: ${msg}`); }
      } as any);

      expect(validationResult.error).toBeFalsy();
    });
  });
});

describe('Cube Validation cache', () => {
  class CollectingErrorReporter extends ErrorReporter {
    public readonly messages: string[] = [];

    public error(message: any) {
      this.messages.push(String(message));
    }
  }

  // Every schema's validate() comes from Joi's shared base prototype
  const joiValidate = () => jest.spyOn(Object.getPrototypeOf(Joi.object()), 'validate');

  const cube = (name: string, measureType: string) => ({
    name,
    sql: () => 'SELECT * FROM public.orders',
    measures: {
      count: { type: measureType },
    },
    dimensions: {
      id: { sql: () => 'id', type: 'number', primaryKey: true },
    },
    fileName: 'orders.js',
  });

  afterEach(() => jest.restoreAllMocks());

  it('skips the schema for an identical definition that already passed', () => {
    const spy = joiValidate();

    const first = new CubeValidator(new CubeSymbols()).validate(cube('cache_hit', 'count'), new CollectingErrorReporter());
    const callsAfterFirst = spy.mock.calls.length;
    const second = new CubeValidator(new CubeSymbols()).validate(cube('cache_hit', 'count'), new CollectingErrorReporter());

    expect(first.error).toBeFalsy();
    expect(second.error).toBeFalsy();
    expect(callsAfterFirst).toBeGreaterThan(0);
    expect(spy.mock.calls.length).toBe(callsAfterFirst);
  });

  it('matches a definition whose keys come in a different order', () => {
    const reordered = {
      fileName: 'orders.js',
      dimensions: {
        id: { primaryKey: true, type: 'number', sql: () => 'id' },
      },
      measures: {
        count: { type: 'count' },
      },
      sql: () => 'SELECT * FROM public.orders',
      name: 'cache_order',
    };
    new CubeValidator(new CubeSymbols()).validate(cube('cache_order', 'count'), new CollectingErrorReporter());

    const spy = joiValidate();
    expect(new CubeValidator(new CubeSymbols()).validate(reordered, new CollectingErrorReporter()).error).toBeFalsy();
    expect(spy).not.toHaveBeenCalled();
  });

  it('validates a failing definition again and reports its errors every time', () => {
    for (let i = 0; i < 2; i++) {
      const reporter = new CollectingErrorReporter();
      const result = new CubeValidator(new CubeSymbols()).validate(cube('cache_invalid', 'not_a_type'), reporter);

      expect(result.error).toBeTruthy();
      expect(reporter.messages.join('\n')).toMatch(/measures\.count/);
    }
  });

  it('validates a definition again when anything in it changed', () => {
    const validator = new CubeValidator(new CubeSymbols());
    expect(validator.validate(cube('cache_changed', 'count'), new CollectingErrorReporter()).error).toBeFalsy();

    const reporter = new CollectingErrorReporter();
    expect(validator.validate(cube('cache_changed', 'not_a_type'), reporter).error).toBeTruthy();
    expect(reporter.messages).not.toHaveLength(0);
  });

  it('sees inherited members of an extending cube', () => {
    const parent = cube('cache_parent', 'count');
    const child = Object.setPrototypeOf({ name: 'cache_child', fileName: 'child.js' }, parent);
    expect(new CubeValidator(new CubeSymbols()).validate(child, new CollectingErrorReporter()).error).toBeFalsy();

    const brokenParent = cube('cache_parent', 'not_a_type');
    const brokenChild = Object.setPrototypeOf({ name: 'cache_child', fileName: 'child.js' }, brokenParent);
    const joiResult = new CubeValidator(new CubeSymbols()).validate(brokenChild, new CollectingErrorReporter());

    expect(joiResult.error).toBeTruthy();
  });
});

describe('Cube Validation error file names', () => {
  type ModelFile = { fileName: string, content: string };

  // Errors of a failed compilation, keyed by the file header they are reported under
  // ('' for the header without a file).
  const compileErrorsByFile = async (files: ModelFile[]): Promise<Record<string, string[]>> => {
    const { compiler } = prepareCompiler(files);

    let error: unknown;

    try {
      await compiler.compile();
    } catch (e) {
      error = e;
    }

    expect(error).toBeInstanceOf(CompileError);

    const errorsByFile: Record<string, string[]> = {};
    let current: string[] | undefined;

    for (const line of (error as CompileError).message.split('\n')) {
      const header = line.match(/^(?:(.+) )?Errors:$/);
      if (header) {
        current = [];
        errorsByFile[header[1] || ''] = current;
      } else if (current && line) {
        current.push(line);
      }
    }

    return errorsByFile;
  };

  const cubeFile = (name: string, body = '', measureType = 'count'): ModelFile => ({
    fileName: `${name}.yml`,
    content: `cubes:
  - name: ${name}
    sql_table: public.${name}
    measures:
      - name: count
        type: ${measureType}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
${body}`,
  });

  it('groups schema validation errors by the file that defines each cube', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      cubeFile('orders', '', 'not_a_type'),
      cubeFile('products', '', 'also_not_a_type'),
    ]);

    expect(Object.keys(errors).sort()).toEqual(['orders.yml', 'products.yml']);
    expect(errors['orders.yml'][0]).toContain('orders cube: (measures.count.type = notAType)');
    expect(errors['products.yml'][0]).toContain('products cube: (measures.count.type = alsoNotAType)');
  });

  it('reports the file of a cube with an invalid sql granularity', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      cubeFile('orders', `      - name: created_at
        sql: created_at
        type: time
        granularities:
          - name: fiscal
            sql: "{CUBE}.created_at"
`),
    ]);

    expect(Object.keys(errors)).toEqual(['orders.yml']);
    expect(errors['orders.yml'].join('\n')).toContain('granularities.fiscal');
  });

  it('reports the file of a view with multiple join paths to the same cube', () => {
    class TestCubeSymbols extends CubeSymbols {
      public constructor(cubes: any[]) {
        super();
        this.cubeList = cubes;
      }

      public getCubeDefinition(cubeName: string) {
        return this.cubeList.find((cube) => cube.name === cubeName)!;
      }
    }

    const reporter = new ErrorReporter();

    new CubeValidator(new TestCubeSymbols([{
      name: 'orders_view',
      isView: true,
      fileName: 'views/orders_view.yml',
      cubes: [
        { joinPath: () => 'A.D.X', prefix: false, includes: ['*'] },
        { joinPath: () => 'A.F.X', prefix: false, includes: ['*'] },
      ],
    }])).compile([], reporter);

    const multiplePathsError = reporter.getErrors().find((e) => e.message.includes('multiple join paths'));
    expect(multiplePathsError?.message).toMatch(/^orders_view cube: /);
    expect(multiplePathsError?.fileName).toBe('views/orders_view.yml');
  });

  it('reports the file of errors raised after validation', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      cubeFile('orders', `    joins:
      - name: missing_cube
        sql: "1 = 1"
        relationship: many_to_one
`),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        includes:
          - missing_member
`,
      },
    ]);

    expect(Object.keys(errors).sort()).toEqual(['orders.yml', 'views/customers_view.yml']);
    expect(errors['orders.yml'].join('\n')).toContain('missing_cube');
    expect(errors['views/customers_view.yml'].join('\n')).toContain('missing_member');
  });

  it('reports the file of a duplicate cube name', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      { ...cubeFile('customers'), fileName: 'customers_copy.yml' },
    ]);

    expect(errors['customers_copy.yml']).toContain('Found duplicate cube name \'customers\'.');
    expect(errors['']).toBeUndefined();
  });

  it('reports the file of a view named like a cube', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      cubeFile('orders'),
      {
        fileName: 'views/customers.yml',
        content: `views:
  - name: customers
    cubes:
      - join_path: orders
        includes: "*"
`,
      },
    ]);

    expect(errors['views/customers.yml']).toContain('Found conflicting cube and view name \'customers\'.');
    expect(errors['']).toBeUndefined();
  });

  it('gives a view created by split the file of its parent view', async () => {
    const { compiler, cubeEvaluator } = prepareCompiler([
      cubeFile('customers'),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        split: true
        includes: "*"
`,
      },
    ]);

    await compiler.compile();

    // Compilers after CubeSymbols walk cubeList and report a split view's errors under its own definition
    const splitView = cubeEvaluator.cubeList.find((cube) => cube.name === 'customers_view_customers');
    expect(splitView?.fileName).toBe('views/customers_view.yml');
    expect(cubeEvaluator.cubesByFileName('views/customers_view.yml').map((cube) => cube.name).sort()).toEqual([
      'customers_view',
      'customers_view_customers',
    ]);
  });

  it('reports the file of a view that references an undefined view group', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      {
        // A YAML view_group is a reference, which throws before this check when it does not resolve
        fileName: 'views/customers_view.js',
        content: `view('customers_view', {
  viewGroup: 'missing_group',
  cubes: [{ joinPath: customers, includes: '*' }],
});
`,
      },
    ]);

    expect(errors).toEqual({
      'views/customers_view.js': [
        'View "customers_view" references view group "missing_group" which is not defined. Define it using view_group(\'missing_group\', { ... }).',
      ],
    });
  });

  it('reports the file of view group errors', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        includes: "*"
`,
      },
      {
        fileName: 'views/sales_group.yml',
        content: `view_groups:
  - name: sales
    includes:
      - missing_view
`,
      },
      {
        fileName: 'views/duplicate_group.yml',
        content: `view_groups:
  - name: sales
    includes:
      - customers_view
`,
      },
      {
        fileName: 'views/invalid_group.yml',
        content: `view_groups:
  - name: invalid
    views:
      - customers_view
    includes:
      - customers_view
`,
      },
    ]);

    expect(Object.keys(errors).sort()).toEqual([
      'views/duplicate_group.yml',
      'views/invalid_group.yml',
      'views/sales_group.yml',
    ]);
    expect(errors['views/duplicate_group.yml'].join('\n')).toContain('View group "sales" already exists!');
    expect(errors['views/invalid_group.yml'].join('\n')).toContain('invalid view group:');
    expect(errors['views/sales_group.yml'].join('\n')).toContain('includes "missing_view" which is not a defined view');
  });

  it('reports the file of an error a compiler throws', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: missing_cube
        includes: "*"
`,
      },
    ]);

    expect(errors).toEqual({
      'views/customers_view.yml': ['customers_view cube: missing_cube is not defined'],
    });
  });

  it('reports the file of an error thrown while evaluating a cube with joins', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('products'),
      cubeFile('orders', `    joins:
      - name: customers
        relationship: many_to_one
        sql: "{CUBE}.customer_id = {customers.id}"
`),
      {
        fileName: 'customers.yml',
        content: `cubes:
  - name: customers
    sql_table: public.customers
    joins:
      - name: products
        relationship: many_to_one
        sql: "{CUBE}.product_id = {products.id}"
    measures:
      - name: count
        type: count
      - name: staged
        type: sum
        sql: "{count}"
        multi_stage: true
        group_by:
          - missing_member
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`,
      },
    ]);

    expect(errors).toEqual({
      'customers.yml': ['customers cube: missing_member is not defined'],
    });
  });

  it('reports the errors thrown for cubes of several files in one run', async () => {
    const evaluateFile = (name: string): ModelFile => ({
      fileName: `${name}.yml`,
      content: `cubes:
  - name: ${name}
    sql_table: public.${name}
    measures:
      - name: count
        type: count
      - name: staged
        type: sum
        sql: "{count}"
        multi_stage: true
        group_by:
          - missing_in_${name}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`,
    });

    const transformFile = (name: string): ModelFile => ({
      fileName: `${name}.yml`,
      content: `cubes:
  - name: ${name}
    sql_table: public.${name}
    measures:
      - name: amount
        sql: amount
        type: sum
        format:
          sql: "'usd'"
      - name: amount___format
        sql: amount
        type: sum
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`,
    });

    // Thrown by CubeEvaluator
    expect(await compileErrorsByFile([evaluateFile('customers'), evaluateFile('orders'), cubeFile('products')])).toEqual({
      'customers.yml': ['customers cube: missing_in_customers is not defined'],
      'orders.yml': ['orders cube: missing_in_orders is not defined'],
    });

    // Thrown by CubeSymbols
    expect(await compileErrorsByFile([transformFile('customers'), transformFile('orders'), cubeFile('products')])).toEqual({
      'customers.yml': ['customers cube: Dynamic format of measure \'amount\' conflicts with existing measure \'amount___format\''],
      'orders.yml': ['orders cube: Dynamic format of measure \'amount\' conflicts with existing measure \'amount___format\''],
    });
  });

  it('reports the errors thrown for views of several files in one run', async () => {
    const viewFile = (name: string): ModelFile => ({
      fileName: `views/${name}.yml`,
      content: `views:
  - name: ${name}
    cubes:
      - join_path: missing_in_${name}
        includes: "*"
`,
    });

    expect(await compileErrorsByFile([cubeFile('customers'), viewFile('first_view'), viewFile('second_view')])).toEqual({
      'views/first_view.yml': ['first_view cube: missing_in_first_view is not defined'],
      'views/second_view.yml': ['second_view cube: missing_in_second_view is not defined'],
    });
  });

  it('keeps reporting other files after an error is thrown', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      cubeFile('orders', `    joins:
      - name: missing_cube
        relationship: many_to_one
        sql: "{CUBE}.customer_id = {missing_cube.id}"
`),
      cubeFile('products', '', 'nonsense'),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: missing_view_cube
        includes: "*"
`,
      },
    ]);

    expect(errors).toEqual({
      'orders.yml': ['orders cube: Cube missing_cube doesn\'t exist'],
      'products.yml': [expect.stringContaining('products cube: (measures.count.type = nonsense) must be one of')],
      'views/customers_view.yml': ['customers_view cube: missing_view_cube is not defined'],
    });
  });

  it('does not report a view group for the split views of a view that failed', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        split: true
        includes: "*"
      - join_path: missing_cube
        split: true
        includes: "*"
`,
      },
      {
        fileName: 'views/groups.yml',
        content: `view_groups:
  - name: sales
    includes:
      - customers_view_customers
`,
      },
    ]);

    expect(errors).toEqual({
      'views/customers_view.yml': ['customers_view cube: missing_cube is not defined'],
    });
  });

  it('does not report a view group for the split views of a view that was not compiled', async () => {
    const groups: ModelFile = {
      fileName: 'views/groups.yml',
      content: `view_groups:
  - name: sales
    includes:
      - customers_view_customers
      - customers_view_summary
      - missing_view
`,
    };

    const view = (includes: string[]): ModelFile => ({
      fileName: 'views/customers_view.yml',
      content: `views:
  - name: customers_view
    cubes:
${includes.map((joinPath) => `      - join_path: ${joinPath}
        split: true
        includes: "*"
`).join('')}`,
    });

    // A name that only starts like a split view of the failed view is still a view that does not exist
    const missingViews = [
      'View group "sales" includes "customers_view_summary" which is not a defined view.',
      'View group "sales" includes "missing_view" which is not a defined view.',
    ];

    // The include that throws comes before the one that would create the split view
    expect(await compileErrorsByFile([cubeFile('customers'), view(['missing_cube', 'customers']), groups])).toEqual({
      'views/customers_view.yml': ['customers_view cube: missing_cube is not defined'],
      'views/groups.yml': missingViews,
    });

    // The view is skipped, because a cube failed
    const brokenCube = (name: string): ModelFile => ({
      fileName: `${name}.yml`,
      content: `cubes:
  - name: ${name}
    sql_table: public.${name}
    measures:
      - name: amount
        sql: amount
        type: sum
        format:
          sql: "'usd'"
      - name: amount___format
        sql: amount
        type: sum
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`,
    });
    const brokenCubeError = (name: string) => [
      `${name} cube: Dynamic format of measure 'amount' conflicts with existing measure 'amount___format'`,
    ];

    expect(await compileErrorsByFile([cubeFile('customers'), brokenCube('orders'), view(['customers']), groups])).toEqual({
      'orders.yml': brokenCubeError('orders'),
      'views/groups.yml': missingViews,
    });

    // The cube that failed is the one the split include points at
    expect(await compileErrorsByFile([brokenCube('customers'), view(['customers']), groups])).toEqual({
      'customers.yml': brokenCubeError('customers'),
      'views/groups.yml': missingViews,
    });
  });

  it('reports an error of the compiler itself once, with its stack', async () => {
    // Every compile phase transforms the cubes with its own CubeSymbols, so each one hits the error
    const transform = jest.spyOn(CubeSymbols.prototype as any, 'transform').mockImplementation(() => {
      throw new TypeError('Cannot read properties of undefined');
    });

    const { compiler } = prepareCompiler([cubeFile('orders')]);

    let error: unknown;
    let transformCalls = 0;

    try {
      await compiler.compile();
    } catch (e) {
      error = e;
    } finally {
      transformCalls = transform.mock.calls.length;
      transform.mockRestore();
    }

    expect(transformCalls).toBeGreaterThan(1);
    expect((error as CompileError).message.match(/TypeError/g)).toHaveLength(1);
    expect((error as CompileError).message).toMatch(
      /^Compile errors:\norders\.yml Errors:\norders cube: TypeError: Cannot read properties of undefined\n\s+at /
    );
  });

  it('names the member whose sql throws', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      {
        fileName: 'orders.yml',
        content: `cubes:
  - name: orders
    sql_table: public.orders
    measures:
      - name: count
        type: count
      - name: ratio
        type: number
        sql: "{count} / {missing_cube.count}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`,
      },
    ]);

    expect(errors).toEqual({
      'orders.yml': ['orders cube: Member \'orders.ratio\': missing_cube is not defined'],
    });
  });

  it('does not report a member that references a cube that failed to transform', async () => {
    const errors = await compileErrorsByFile([
      {
        fileName: 'customers.yml',
        content: `cubes:
  - name: customers
    sql_table: public.customers
    measures:
      - name: count
        type: count
      - name: amount
        sql: amount
        type: sum
        format:
          sql: "'usd'"
      - name: amount___format
        sql: amount
        type: sum
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`,
      },
      {
        fileName: 'orders.yml',
        content: `cubes:
  - name: orders
    sql_table: public.orders
    measures:
      - name: count
        type: count
      - name: ratio
        type: number
        sql: "{count} / {customers.count}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`,
      },
    ]);

    expect(errors).toEqual({
      'customers.yml': ['customers cube: Dynamic format of measure \'amount\' conflicts with existing measure \'amount___format\''],
    });
  });

  it('does not report a view for a cube that failed to evaluate', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('orders', `    joins:
      - name: customers
        relationship: many_to_one
        sql: "{CUBE}.customer_id = {customers.id}"
`),
      {
        fileName: 'customers.yml',
        content: `cubes:
  - name: customers
    sql_table: public.customers
    measures:
      - name: count
        type: count
      - name: staged
        type: sum
        sql: "{count}"
        multi_stage: true
        group_by:
          - missing_member
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`,
      },
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        includes: "*"
    folders:
      - name: all
        includes:
          - join_path: customers
`,
      },
      {
        fileName: 'views/orders_view.yml',
        content: `views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: "*"
      - join_path: orders.customers
        prefix: true
        includes: "*"
    folders:
      - name: customers
        includes:
          - join_path: orders.customers
`,
      },
    ]);

    expect(errors).toEqual({
      'customers.yml': ['customers cube: missing_member is not defined'],
    });
  });

  it('does not report a view for a cube that failed to transform', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers', `    joins:
      - name: orders
        relationship: one_to_many
        sql: "{CUBE}.id = {orders.customer_id}"
`),
      {
        fileName: 'orders.yml',
        content: `cubes:
  - name: orders
    sql_table: public.orders
    measures:
      - name: count
        type: count
      - name: amount
        sql: amount
        type: sum
        format:
          sql: "'usd'"
      - name: amount___format
        sql: amount
        type: sum
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
`,
      },
      {
        fileName: 'views/orders_view.yml',
        content: `views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes:
          - amount
          - status
`,
      },
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        includes: "*"
      - join_path: customers.orders
        prefix: true
        includes:
          - amount
    folders:
      - name: orders
        includes:
          - join_path: customers.orders
      - name: all
        includes: "*"
`,
      },
    ]);

    expect(errors).toEqual({
      'orders.yml': ['orders cube: Dynamic format of measure \'amount\' conflicts with existing measure \'amount___format\''],
    });
  });

  it('reports a view that includes a member its cube does not define', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        includes:
          - count
          - missing_member
`,
      },
    ]);

    expect(errors).toEqual({
      'views/customers_view.yml': [
        'customers_view cube: Member \'missing_member\' is included in \'customers_view\' but not defined in any cube',
      ],
    });
  });

  it('does not report a join or a view folder for a cube that failed validation', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers', '', 'nonsense'),
      cubeFile('orders', `    joins:
      - name: customers
        relationship: many_to_one
        sql: "{CUBE}.customer_id = {customers.id}"
`),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        includes: "*"
    folders:
      - name: all
        includes:
          - join_path: customers
`,
      },
    ]);

    expect(errors).toEqual({
      'customers.yml': [expect.stringContaining('customers cube: (measures.count.type = nonsense) must be one of')],
    });
  });

  it('reports a join to a cube that is not defined', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('orders', `    joins:
      - name: missing_cube
        relationship: many_to_one
        sql: "{CUBE}.customer_id = {missing_cube.id}"
`),
    ]);

    expect(errors).toEqual({
      'orders.yml': ['orders cube: Cube missing_cube doesn\'t exist'],
    });
  });

  it('reports a view folder with a join path to a view, whatever the order of the views', async () => {
    const view = (name: string, folderPath?: string): string => `  - name: ${name}
    cubes:
      - join_path: customers
        includes: "*"
${folderPath ? `    folders:
      - name: all
        includes:
          - join_path: ${folderPath}
` : ''}`;

    // The folder points at a view evaluated after its own view, then at one evaluated before it
    const later = await compileErrorsByFile([
      cubeFile('customers'),
      { fileName: 'views.yml', content: `views:\n${view('view_a', 'view_b')}${view('view_b')}` },
    ]);
    const earlier = await compileErrorsByFile([
      cubeFile('customers'),
      { fileName: 'views.yml', content: `views:\n${view('view_b')}${view('view_a', 'view_b')}` },
    ]);

    const expected = {
      'views.yml': ['Cannot use view \'view_b\' in join_path \'view_b\' (folder \'all\' of \'view_a\'). Only cubes are allowed'],
    };

    expect(later).toEqual(expected);
    expect(earlier).toEqual(expected);
  });

  it('reports a view folder with a join path to a cube that is not defined', async () => {
    const errors = await compileErrorsByFile([
      cubeFile('customers'),
      {
        fileName: 'views/customers_view.yml',
        content: `views:
  - name: customers_view
    cubes:
      - join_path: customers
        includes: "*"
    folders:
      - name: all
        includes:
          - join_path: missing_cube
`,
      },
    ]);

    expect(errors).toEqual({
      'views/customers_view.yml': [expect.stringContaining('missing_cube')],
    });
  });

  it('reports the file of a duplicate context', async () => {
    const errors = await compileErrorsByFile([
      { fileName: 'a.js', content: 'context(\'sales\', { contextMembers: [] });' },
      { fileName: 'b.js', content: 'context(\'sales\', { contextMembers: [] });' },
    ]);

    expect(errors).toEqual({ 'b.js': ['Context "sales" already exists!'] });
  });

  it('reports the file of a cube validated with an unscoped reporter', () => {
    const cubeValidator = new CubeValidator(new CubeSymbols());
    const errorReporter = new ErrorReporter(null, [], { logger: () => { /* empty */ } });

    cubeValidator.validate({ name: 'orders', fileName: 'orders.yml' }, errorReporter);

    expect(errorReporter.getErrors().length).toBeGreaterThan(0);
    expect(errorReporter.getErrors().map((e) => e.fileName)).toEqual(
      errorReporter.getErrors().map(() => 'orders.yml')
    );
  });

  describe('extends across cubes and views', () => {
    const ordersView: ModelFile = {
      fileName: 'orders_view.yml',
      content: `views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: "*"
`,
    };

    const childFile = (content: string): ModelFile => ({ fileName: 'child.yml', content });

    it.each([
      ['with no parameters of its own', ''],
      ['with sql_table', '    sql_table: public.other_orders\n'],
      ['with a measure of its own', '    measures:\n      - name: total\n        sql: amount\n        type: sum\n'],
    ])('reports a cube that extends a view %s', async (_, body) => {
      const errors = await compileErrorsByFile([
        cubeFile('orders'),
        ordersView,
        childFile(`cubes:\n  - name: child\n    extends: orders_view\n${body}`),
      ]);

      expect(errors).toEqual({
        'child.yml': [
          "child cube: Cube 'child' can't extend view 'orders_view': a cube can extend only a cube. To reuse the view, define 'child' as a view",
        ],
      });
    });

    it('reports a view that extends a cube', async () => {
      const errors = await compileErrorsByFile([
        cubeFile('orders'),
        childFile('views:\n  - name: child\n    extends: orders\n'),
      ]);

      expect(errors).toEqual({
        'child.yml': [
          "child cube: View 'child' can't extend cube 'orders': a view can extend only a view. To reuse the cube's members, include them with 'cubes'",
        ],
      });
    });

    it('reports a chain of cubes only where the kind changes', async () => {
      const errors = await compileErrorsByFile([
        cubeFile('orders'),
        ordersView,
        childFile('cubes:\n  - name: child\n    extends: orders_view\n'),
        { fileName: 'grandchild.yml', content: 'cubes:\n  - name: grandchild\n    extends: child\n' },
      ]);

      expect(errors).toEqual({
        'child.yml': [
          "child cube: Cube 'child' can't extend view 'orders_view': a cube can extend only a cube. To reuse the view, define 'child' as a view",
        ],
      });
    });

    it('reports a chain of views only where the kind changes', async () => {
      const errors = await compileErrorsByFile([
        cubeFile('orders'),
        childFile('views:\n  - name: child\n    extends: orders\n'),
        { fileName: 'grandchild.yml', content: 'views:\n  - name: grandchild\n    extends: child\n' },
      ]);

      expect(errors).toEqual({
        'child.yml': [
          "child cube: View 'child' can't extend cube 'orders': a view can extend only a view. To reuse the cube's members, include them with 'cubes'",
        ],
      });
    });

    it('reports a JavaScript cube that extends a view', async () => {
      const errors = await compileErrorsByFile([
        cubeFile('orders'),
        ordersView,
        { fileName: 'child.js', content: 'cube(`child`, { extends: orders_view, sql_table: `public.other_orders` });' },
      ]);

      expect(errors).toEqual({
        'child.js': [
          "child cube: Cube 'child' can't extend view 'orders_view': a cube can extend only a cube. To reuse the view, define 'child' as a view",
        ],
      });
    });
  });
});
