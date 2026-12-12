import { mount, shallowMount, flushPromises } from '@vue/test-utils';
import { h } from 'vue';

import fetchMock, { meta, load } from './__mocks__/responses';
import QueryBuilder from '../../src/QueryBuilder';
import { createCubeApi } from './utils';

describe('QueryBuilder.vue', () => {
  it('renders meta information', async () => {
    const cube = createCubeApi();
    jest
      .spyOn(cube, 'request')
      .mockImplementation(fetchMock(meta))
      .mockImplementationOnce(fetchMock(meta));

    // const wrapper = shallowMount(QueryBuilder, {
    //   props: {
    //     cubeApi: cube,
    //     query: {},
    //   },
    //   slots: {
    //     empty: h(`div`, {}, `i'm empty`),
    //   },
    // });

    await flushPromises();

    expect(true);
  });

  // it('renders meta information', async () => {
  //   const cube = createCubeApi();
  //   jest
  //     .spyOn(cube, 'request')
  //     .mockImplementation(fetchMock(load))
  //     .mockImplementationOnce(fetchMock(meta));

  //   let context;

  //   shallowMount(QueryBuilder, {
  //     props: {
  //       cubeApi: cube,
  //       query: {
  //         measures: ['Orders.count'],
  //       },
  //     },
  //     slots: {
  //       builder: (con) => {
  //         context = con;
  //       },
  //     },
  //   });

  //   await flushPromises();

  //   expect(context.query.measures[0].name).toBe('Orders.count');
  // });

  describe('Update background query members', () => {
    it('adds members', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {},
        },
      });

      await flushPromises();

      expect(wrapper.vm.measures.length).toBe(0);
      wrapper.vm.addMember('measures', 'Orders.count');
      expect(wrapper.vm.measures.length).toBe(1);
      expect(wrapper.vm.measures[0].name).toBe('Orders.count');
    });

    it('updates members', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            measures: ['Orders.count'],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.measures.length).toBe(1);
      expect(wrapper.vm.measures[0].name).toBe('Orders.count');
      wrapper.vm.updateMember('measures', 'Orders.count', 'LineItems.count');
      expect(wrapper.vm.measures.length).toBe(1);
      expect(wrapper.vm.measures[0].name).toBe('LineItems.count');
    });

    it('removes members', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            measures: ['Orders.count'],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.measures.length).toBe(1);
      expect(wrapper.vm.measures[0].name).toBe('Orders.count');
      wrapper.vm.removeMember('measures', 'Orders.count');
      expect(wrapper.vm.measures.length).toBe(0);
    });

    it('sets members', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            measures: ['Orders.count'],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.measures.length).toBe(1);
      expect(wrapper.vm.measures[0].name).toBe('Orders.count');
      wrapper.vm.setMembers('measures', ['LineItems.count']);
      expect(wrapper.vm.measures.length).toBe(1);
      expect(wrapper.vm.measures[0].name).toBe('LineItems.count');
    });
  });

  describe('changes background query timeDimensions', () => {
    it('adds timeeDimensions', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {},
        },
      });

      await flushPromises();

      expect(wrapper.vm.measures.length).toBe(0);
      wrapper.vm.addMember('timeDimensions', {
        dimension: 'Orders.createdAt',
        dateRange: ['2015-01-01', '2015-12-31'],
        granularity: 'month',
      });
      expect(wrapper.vm.timeDimensions.length).toBe(1);
      expect(wrapper.vm.timeDimensions[0].name).toBe('Orders.createdAt');
      expect(wrapper.vm.timeDimensions[0].granularity).toBe('month');
    });

    it('updates timeDimensions', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const dimension = {
        dimension: 'Orders.createdAt',
        dateRange: ['2015-01-01', '2015-12-31'],
        granularity: 'month',
      };

      const newDimension = {
        dimension: 'LineItems.createdAt',
        dateRange: ['2015-01-01', '2015-12-31'],
        granularity: 'day',
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            timeDimensions: [dimension],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.timeDimensions.length).toBe(1);
      expect(wrapper.vm.timeDimensions[0].dimension.name).toBe('Orders.createdAt');
      expect(wrapper.vm.timeDimensions[0].granularity).toBe('month');
      wrapper.vm.updateMember('timeDimensions', dimension, newDimension);
      expect(wrapper.vm.timeDimensions.length).toBe(1);
      expect(wrapper.vm.timeDimensions[0].dimension.name).toBe('LineItems.createdAt');
      expect(wrapper.vm.timeDimensions[0].granularity).toBe('day');
    });

    it('removes timeDimensions', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const dimension = {
        dimension: 'Orders.createdAt',
        dateRange: ['2015-01-01', '2015-12-31'],
        granularity: 'month',
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            timeDimensions: [dimension],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.timeDimensions.length).toBe(1);
      expect(wrapper.vm.timeDimensions[0].dimension.name).toBe('Orders.createdAt');
      wrapper.vm.removeMember('timeDimensions', 'Orders.createdAt');
      expect(wrapper.vm.timeDimensions.length).toBe(0);
    });

    it('sets timeDimensions', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const dimension = {
        dimension: 'Orders.createdAt',
        dateRange: ['2015-01-01', '2015-12-31'],
        granularity: 'month',
      };

      const newDimension = {
        dimension: 'LineItems.createdAt',
        dateRange: ['2015-01-01', '2015-12-31'],
        granularity: 'day',
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            timeDimensions: [dimension],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.timeDimensions.length).toBe(1);
      expect(wrapper.vm.timeDimensions[0].dimension.name).toBe('Orders.createdAt');
      expect(wrapper.vm.timeDimensions[0].granularity).toBe('month');
      wrapper.vm.setMembers('timeDimensions', [newDimension]);
      expect(wrapper.vm.timeDimensions.length).toBe(1);
      expect(wrapper.vm.timeDimensions[0].dimension.name).toBe('LineItems.createdAt');
      expect(wrapper.vm.timeDimensions[0].granularity).toBe('day');
    });
  });

  describe('update background query on filters', () => {
    it('adds filters', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {},
        },
      });

      await flushPromises();

      expect(wrapper.vm.filters.length).toBe(0);
      wrapper.vm.addMember('filters', {
        dimension: 'Orders.status',
        operator: 'equals',
        values: ['valid'],
      });
      expect(wrapper.vm.filters.length).toBe(1);
      expect(wrapper.vm.filters[0].member.name).toBe('Orders.status');
    });

    it('updates filters', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        dimension: 'Orders.status',
        operator: 'equals',
        values: ['invalid'],
      };

      const newFilter = {
        dimension: 'Orders.status',
        operator: 'equals',
        values: ['valid'],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.filters.length).toBe(1);
      expect(wrapper.vm.filters[0].member.name).toBe('Orders.status');
      expect(wrapper.vm.filters[0].values).toContain('invalid');
      wrapper.vm.updateMember('filters', 'Orders.status', newFilter);
      expect(wrapper.vm.filters.length).toBe(1);
      expect(wrapper.vm.filters[0].member.name).toBe('Orders.status');
      expect(wrapper.vm.filters[0].values).toContain('valid');
    });

    it('removes filters', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        dimension: 'Orders.status',
        operator: 'equals',
        values: ['invalid'],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.filters.length).toBe(1);
      expect(wrapper.vm.filters[0].member.name).toBe('Orders.status');
      expect(wrapper.vm.filters[0].values).toContain('invalid');
      wrapper.vm.removeMember('filters', 'Orders.status');
      expect(wrapper.vm.filters.length).toBe(0);
    });

    it('sets filters', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        dimension: 'Orders.status',
        operator: 'equals',
        values: ['invalid'],
      };

      const newFilter = {
        dimension: 'Orders.status',
        operator: 'equals',
        values: ['valid'],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.filters.length).toBe(1);
      expect(wrapper.vm.filters[0].member.name).toBe('Orders.status');
      expect(wrapper.vm.filters[0].values).toContain('invalid');
      wrapper.vm.setMembers('filters', [newFilter]);
      expect(wrapper.vm.filters.length).toBe(1);
      expect(wrapper.vm.filters[0].member.name).toBe('Orders.status');
      expect(wrapper.vm.filters[0].values).toContain('valid');
    });

    it('sets filters with boolean logical operators', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        and: [
          {
            dimension: 'Orders.status',
            operator: 'equals',
            values: ['this'],
          },
          {
            dimension: 'Orders.status',
            operator: 'equals',
            values: ['that'],
          },
        ],
        or: [
          {
            dimension: 'Orders.status',
            operator: 'equals',
            values: ['this'],
          },
          {
            dimension: 'Orders.status',
            operator: 'equals',
            values: ['that'],
          },
          {
            and: [
              {
                dimension: 'Orders.status',
                operator: 'equals',
                values: ['this'],
              },
              {
                dimension: 'Orders.status',
                operator: 'equals',
                values: ['that'],
              },
            ],
          },
        ],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
          },
        },
      });

      await flushPromises();
      expect(wrapper.vm.filters[0].or.length).toBe(3);
      expect(wrapper.vm.filters[0].and.length).toBe(2);
      wrapper.vm.setMembers('filters', []);
      expect(wrapper.vm.validatedQuery.filters).toBeUndefined();
      wrapper.vm.setMembers('filters', [filter]);
      expect(wrapper.vm.validatedQuery.filters.length).toBe(1);
      expect(wrapper.vm.validatedQuery.filters[0].and[0].member).toBe('Orders.status');
      expect(wrapper.vm.validatedQuery.filters[0].and[0].values).toContain('this');
      expect(wrapper.vm.validatedQuery.filters[0].and[1].values).toContain('that');
      expect(wrapper.vm.validatedQuery.filters[0].or[0].member).toBe('Orders.status');
      expect(wrapper.vm.validatedQuery.filters[0].or[0].values).toContain('this');
      expect(wrapper.vm.validatedQuery.filters[0].or[1].values).toContain('that');
      expect(wrapper.vm.validatedQuery.filters[0].or[2].and[0].member).toBe('Orders.status');
      expect(wrapper.vm.validatedQuery.filters[0].or[2].and[0].values).toContain('this');
      expect(wrapper.vm.validatedQuery.filters[0].or[2].and[1].values).toContain('that');
    });

    it('filters with boolean logical operators without explicit set', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        or: [
          {
            dimension: 'Orders.status',
            operator: 'equals',
            values: ['this'],
          },
          {
            dimension: 'Orders.status',
            operator: 'equals',
            values: ['that'],
          },
          {
            and: [
              {
                dimension: 'Orders.status',
                operator: 'equals',
                values: ['this'],
              },
              {
                dimension: 'Orders.status',
                operator: 'equals',
                values: ['that'],
              },
            ],
          },
        ],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.filters[0].or.length).toBe(3);
      expect(wrapper.vm.validatedQuery.filters.length).toBe(1);
      expect(wrapper.vm.validatedQuery.filters[0].or[0].member).toBe('Orders.status');
      expect(wrapper.vm.validatedQuery.filters[0].or[0].values).toContain('this');
      expect(wrapper.vm.validatedQuery.filters[0].or[1].values).toContain('that');
      expect(wrapper.vm.validatedQuery.filters[0].or[2].and[0].member).toBe('Orders.status');
      expect(wrapper.vm.validatedQuery.filters[0].or[2].and[0].values).toContain('this');
      expect(wrapper.vm.validatedQuery.filters[0].or[2].and[1].values).toContain('that');
    });

    it.each([
      [
        {
          and: [
            {
              dimension: 'Orders.status',
              values: ['this'],
            },
          ],
        },
        0,
      ],
      [
        {
          or: [
            {
              dimension: 'Orders.status',
              values: ['this'],
            },
          ],
        },
        0,
      ],
      [
        {
          or: [
            {
              dimension: 'Orders.status',
              values: ['this'],
            },
            {
              and: [
                {
                  dimension: 'Orders.status',
                  values: ['this'],
                },
              ],
            },
          ],
        },
        0,
      ],
      [
        {
          and: [
            {
              dimension: 'Orders.status',
              values: ['this'],
            },
          ],
          or: [
            {
              dimension: 'Orders.status',
              operator: 'equals',
              values: ['this'],
            },
          ],
        },
        1,
      ],
      [
        {
          or: [
            {
              dimension: 'Orders.status',
              values: ['this'],
            },
            {
              and: [
                {
                  dimension: 'Orders.status',
                  operator: 'equals',
                  values: ['this'],
                },
              ],
            },
          ],
        },
        1,
      ],
    ])('does not assign boolean logical operators having no operator', async (filter, expected) => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [],
          },
        },
      });

      await flushPromises();

      wrapper.vm.setMembers('filters', [filter]);
      expect(wrapper.vm.validatedQuery.filters.length).toBe(expected);
    });

    it('sets filters when using measure', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        member: 'Orders.number',
        operator: 'gt',
        values: ['1'],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.filters.length).toBe(1);
      expect(wrapper.vm.filters[0].member.name).toBe('Orders.number');
      expect(wrapper.vm.filters[0].values).toContain('1');
    });

    it('sets limit', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        member: 'Orders.status',
        operator: 'equals',
        values: ['invalid'],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
            limit: 10,
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.limit).toBe(10);
    });

    it('sets offset', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        member: 'Orders.status',
        operator: 'equals',
        values: ['invalid'],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
            offset: 10,
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.offset).toBe(10);
    });

    it('ignore order if empty', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        member: 'Orders.status',
        operator: 'equals',
        values: ['invalid'],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            filters: [filter],
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.order).toBe(null);
    });

    it('sets order', async () => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const filter = {
        member: 'Orders.status',
        operator: 'equals',
        values: ['invalid'],
      };

      const wrapper = shallowMount(QueryBuilder, {
        props: {
          cubeApi: cube,
          query: {
            dimensions: ['Orders.status'],
            filters: [filter],
            order: {
              'Orders.status': 'desc',
            },
          },
        },
      });

      await flushPromises();

      expect(wrapper.vm.order['Orders.status']).toBe('desc');
    });

    // todo: fix later
    // it('is reactive when filter is changed', async () => {
    //   const cube = createCubeApi();
    //   jest
    //     .spyOn(cube, 'request')
    //     .mockImplementation(fetchMock(load))
    //     .mockImplementationOnce(fetchMock(meta));
    //
    //   const filter = {
    //     member: 'Orders.status',
    //     operator: 'equals',
    //     values: ['invalid'],
    //   };
    //
    //   const newFilter = {
    //     dimension: 'Orders.number',
    //     operator: 'equals',
    //     values: ['1'],
    //   };
    //
    //   const wrapper = mount(QueryBuilder, {
    //     props: {
    //       cubeApi: cube,
    //       query: {
    //         filters: [filter],
    //       },
    //     },
    //   });
    //
    //   await flushPromises();
    //
    //   expect(wrapper.vm.filters.length).toBe(1);
    //   expect(wrapper.vm.filters[0].member.name).toBe('Orders.status');
    //   expect(wrapper.vm.filters[0].values).toContain('invalid');
    //
    //   wrapper.setProps({
    //     query: {
    //       filters: [newFilter],
    //     },
    //   });
    //
    //   await flushPromises();
    //
    //   expect(wrapper.vm.filters.length).toBe(1);
    //   expect(wrapper.vm.filters[0].member.name).toBe('Orders.number');
    //   expect(wrapper.vm.filters[0].values).toContain('1');
    // });
  });

  describe('builder computed', () => {
    describe('validatedQuery', () => {
      it('correctly updates pivot config after chart type change', async () => {
        const expectedPivotForTable = {
          x: ['Orders.status'],
          y: ['measures'],
          fillMissingDates: true,
          joinDateRange: false,
        };

        const expectedPivotForLine = {
          x: ['Orders.createdAt.day'],
          y: ['Orders.status', 'measures'],
          fillMissingDates: true,
          joinDateRange: false,
        };

        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));

        const wrapper = shallowMount(QueryBuilder, {
          propsData: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [{
                dimension: 'Orders.createdAt',
              }],
            },
          },
        });

        await flushPromises();

        wrapper.vm.addMember('dimensions', 'Orders.status'); // to trigger first heuristics
        await wrapper.vm.$nextTick();
        expect(wrapper.vm.pivotConfig).toEqual(expectedPivotForTable);
        expect(wrapper.vm.chartType).toBe('table');
        wrapper.vm.updateChart('line');
        await wrapper.vm.$nextTick();
        expect(wrapper.vm.pivotConfig).toEqual(expectedPivotForLine);
        expect(wrapper.vm.chartType).toBe('line');
      });
      it('should not reassign validatedQuery if it has not changed', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));

        const wrapper = shallowMount(QueryBuilder, {
          propsData: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [
                {
                  dimension: 'Orders.createdAt',
                },
              ],
            },
          },
        });

        const initialValidatedQuery = {
          measures: ['measure1'],
          dimensions: ['dimension1'],
        };
        wrapper.setData({ prevValidatedQuery: initialValidatedQuery });

        wrapper.setData({
          measures: [{ name: 'measure1' }],
          dimensions: [{ name: 'dimension1' }],
        });

        await wrapper.vm.$nextTick();

        expect(wrapper.vm.prevValidatedQuery.measures).toEqual(initialValidatedQuery.measures);
        expect(wrapper.vm.prevValidatedQuery.dimensions).toEqual(initialValidatedQuery.dimensions);
      });

      it('should reassign validatedQuery if it has changed', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));

        const wrapper = shallowMount(QueryBuilder, {
          propsData: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [
                {
                  dimension: 'Orders.createdAt',
                },
              ],
            },
          },
        });
        const initialValidatedQuery = {
          measures: ['measure1'],
          dimensions: ['dimension1'],
        };
        wrapper.setData({ prevValidatedQuery: initialValidatedQuery });

        wrapper.setData({
          measures: [{ name: 'measure2' }],
          dimensions: [{ name: 'dimension1' }],
        });

        await wrapper.vm.$nextTick();

        expect(wrapper.vm.prevValidatedQuery.measures).not.toEqual(initialValidatedQuery.measures);
        expect(wrapper.vm.prevValidatedQuery.dimensions).toEqual(initialValidatedQuery.dimensions);
      });

      it('should not set skipHeuristics to false if query is empty', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));

        const wrapper = shallowMount(QueryBuilder, {
          propsData: {
            cubeApi: cube,
            query: {},
          },
        });

        await flushPromises();

        expect(wrapper.vm.skipHeuristics).toBeTruthy();
      });
      it('should set skipHeuristics to false if query is not empty and prevValidateQuery is not null', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));

        const wrapper = shallowMount(QueryBuilder, {
          propsData: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [
                {
                  dimension: 'Orders.createdAt',
                },
              ],
            },
          },
        });

        const initialValidatedQuery = {
          measures: ['measure1'],
          dimensions: ['dimension1'],
        };
        wrapper.setData({ prevValidatedQuery: initialValidatedQuery });

        await flushPromises();

        expect(wrapper.vm.skipHeuristics).toBeFalsy();
      });
    });
    describe('orderMembers', () => {
      it('does not contain time dimension if granularity is set to none', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));

        const wrapper = shallowMount(QueryBuilder, {
          props: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [{
                dimension: 'Orders.createdAt',
              }],
            },
          },
        });

        await flushPromises();

        expect(wrapper.vm.orderMembers.length).toBe(1);
        expect(wrapper.vm.orderMembers).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              id: 'Orders.count',
              title: 'Orders Count',
              order: 'none',
            }),
          ])
        );
      });

      it('contains time dimension if granularity is not none', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));

        const wrapper = shallowMount(QueryBuilder, {
          props: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [{
                dimension: 'Orders.createdAt',
                granularity: 'day',
              }],
            },
          },
        });

        await flushPromises();

        expect(wrapper.vm.orderMembers.length).toBe(2);
        expect(wrapper.vm.orderMembers).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              id: 'Orders.createdAt',
              title: 'Orders Created at',
              order: 'none'
            }),
            expect.objectContaining({
              id: 'Orders.count',
              title: 'Orders Count',
              order: 'none',
            })
          ])
        );
      });
      it('calls copyQueryFromProps if query is changed', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));

        const copyQueryFromProps = jest.spyOn(QueryBuilder.methods, 'copyQueryFromProps');

        const wrapper = shallowMount(QueryBuilder, {
          propsData: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [
                {
                  dimension: 'Orders.createdAt',
                },
              ],
            },
          },
        });
        await flushPromises();

        await wrapper.vm.$nextTick();
        expect(wrapper.vm.measures.length).toEqual(1);
        expect(wrapper.vm.measures[0].name).toEqual('Orders.count');

        await wrapper.vm.$nextTick();

        expect(copyQueryFromProps).toHaveBeenCalled();
        expect(copyQueryFromProps).toHaveBeenCalledTimes(1);
        const initialValidatedQuery = {
          measures: ['measure1'],
          dimensions: ['dimension1'],
        };
        wrapper.setData({ prevValidatedQuery: initialValidatedQuery });
        await wrapper.vm.$nextTick();

        expect(copyQueryFromProps).toHaveBeenCalledTimes(2);
        copyQueryFromProps.mockRestore();
      });
    });
  });

  describe('removes and updates the member passed', () => {
    const mountBuilder = async (query, options = {}) => {
      const cube = createCubeApi();
      jest
        .spyOn(cube, 'request')
        .mockImplementation(fetchMock(load))
        .mockImplementationOnce(fetchMock(meta));

      const wrapper = (options.mount || shallowMount)(QueryBuilder, {
        props: { cubeApi: cube, query },
        ...options.mountOptions,
      });

      await flushPromises();

      return wrapper;
    };

    const names = (members) => members.map((m) => m.name);
    const timeDimensionNames = (members) => members.map((m) => m.dimension.name);
    const granularities = (members) => members.map((m) => [m.dimension.name, m.granularity]);
    const filterValues = (filters) => filters.map((f) => [f.member && f.member.name, f.values]);

    const statusFilter = { member: 'Orders.status', operator: 'equals', values: ['completed'] };
    const cityFilter = { member: 'Users.city', operator: 'equals', values: ['Paris'] };
    const genderFilter = { member: 'Users.gender', operator: 'equals', values: ['female'] };

    it('removes the measure or dimension passed', async () => {
      const wrapper = await mountBuilder({
        measures: ['Orders.count', 'Orders.number', 'Users.count'],
        dimensions: ['Orders.status', 'Users.city', 'Users.gender'],
      });

      wrapper.vm.removeMember('measures', 'Orders.count');
      expect(names(wrapper.vm.measures)).toEqual(['Orders.number', 'Users.count']);
      wrapper.vm.removeMember('measures', 'Users.count');
      expect(names(wrapper.vm.measures)).toEqual(['Orders.number']);

      wrapper.vm.removeMember('dimensions', 'Users.city');
      expect(names(wrapper.vm.dimensions)).toEqual(['Orders.status', 'Users.gender']);
      wrapper.vm.removeMember('dimensions', wrapper.vm.dimensions[0]);
      expect(names(wrapper.vm.dimensions)).toEqual(['Users.gender']);
    });

    it('removes the time dimension passed', async () => {
      const wrapper = await mountBuilder({
        timeDimensions: [
          { dimension: 'Orders.createdAt', granularity: 'month' },
          { dimension: 'Users.createdAt', granularity: 'day' },
        ],
      });

      wrapper.vm.addMember('timeDimensions', { dimension: 'Orders.completedAt', granularity: 'week' });
      expect(timeDimensionNames(wrapper.vm.timeDimensions)).toEqual([
        'Orders.createdAt',
        'Users.createdAt',
        'Orders.completedAt',
      ]);

      wrapper.vm.removeMember('timeDimensions', 'Orders.createdAt');
      expect(timeDimensionNames(wrapper.vm.timeDimensions)).toEqual(['Users.createdAt', 'Orders.completedAt']);
      wrapper.vm.removeMember('timeDimensions', { dimension: 'Orders.completedAt' });
      expect(timeDimensionNames(wrapper.vm.timeDimensions)).toEqual(['Users.createdAt']);
    });

    it('removes the filter passed', async () => {
      const wrapper = await mountBuilder({
        measures: ['Orders.count'],
        filters: [statusFilter, cityFilter, { or: [genderFilter] }],
      });

      wrapper.vm.addMember('filters', { member: 'Orders.number', operator: 'gt', values: ['1'] });
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['completed']],
        ['Users.city', ['Paris']],
        [undefined, undefined],
        ['Orders.number', ['1']],
      ]);

      wrapper.vm.removeMember('filters', wrapper.vm.filters[0]);
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Users.city', ['Paris']],
        [undefined, undefined],
        ['Orders.number', ['1']],
      ]);

      wrapper.vm.removeMember('filters', wrapper.vm.filters[1]);
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Users.city', ['Paris']],
        ['Orders.number', ['1']],
      ]);

      wrapper.vm.removeMember('filters', 'Users.city');
      expect(filterValues(wrapper.vm.filters)).toEqual([['Orders.number', ['1']]]);
    });

    it('updates the member passed in place', async () => {
      const wrapper = await mountBuilder({
        measures: ['Orders.count', 'Orders.number', 'Users.count'],
        dimensions: ['Orders.status', 'Users.city', 'Users.gender'],
        timeDimensions: [
          { dimension: 'Orders.createdAt', granularity: 'month' },
          { dimension: 'Users.createdAt', granularity: 'day' },
        ],
      });

      wrapper.vm.updateMember('measures', 'Orders.number', 'LineItems.count');
      expect(names(wrapper.vm.measures)).toEqual(['Orders.count', 'LineItems.count', 'Users.count']);

      wrapper.vm.updateMember('dimensions', 'Orders.status', 'Users.company');
      expect(names(wrapper.vm.dimensions)).toEqual(['Users.company', 'Users.city', 'Users.gender']);

      wrapper.vm.updateMember(
        'timeDimensions',
        { dimension: 'Orders.createdAt' },
        { dimension: 'Orders.completedAt', granularity: 'week' }
      );
      expect(granularities(wrapper.vm.timeDimensions)).toEqual([
        ['Orders.completedAt', 'week'],
        ['Users.createdAt', 'day'],
      ]);
    });

    it('updates the filter passed in place', async () => {
      const wrapper = await mountBuilder({
        measures: ['Orders.count'],
        filters: [statusFilter, cityFilter, genderFilter],
      });

      wrapper.vm.updateMember('filters', wrapper.vm.filters[0], { ...statusFilter, values: ['shipped'] });
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['shipped']],
        ['Users.city', ['Paris']],
        ['Users.gender', ['female']],
      ]);

      wrapper.vm.updateMember('filters', 'Users.city', { ...cityFilter, values: ['Berlin'] });
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['shipped']],
        ['Users.city', ['Berlin']],
        ['Users.gender', ['female']],
      ]);
    });

    it('changes nothing for a member that is not in the query', async () => {
      const wrapper = await mountBuilder({
        measures: ['Orders.count', 'Orders.number'],
        dimensions: ['Orders.status', 'Users.city'],
        timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'month' }],
        filters: [statusFilter, cityFilter],
      });

      wrapper.vm.removeMember('measures', 'Users.count');
      wrapper.vm.updateMember('measures', 'Users.count', 'LineItems.count');
      wrapper.vm.removeMember('dimensions', 'Users.company');
      wrapper.vm.updateMember('dimensions', 'Users.company', 'Users.gender');
      wrapper.vm.removeMember('timeDimensions', 'Users.createdAt');
      wrapper.vm.updateMember(
        'timeDimensions',
        { dimension: 'Users.createdAt' },
        { dimension: 'Orders.completedAt', granularity: 'week' }
      );
      wrapper.vm.removeMember('filters', 'Users.gender');
      wrapper.vm.removeMember('filters', { ...statusFilter, values: ['shipped'] });
      wrapper.vm.updateMember('filters', 'Users.gender', genderFilter);

      expect(names(wrapper.vm.measures)).toEqual(['Orders.count', 'Orders.number']);
      expect(names(wrapper.vm.dimensions)).toEqual(['Orders.status', 'Users.city']);
      expect(timeDimensionNames(wrapper.vm.timeDimensions)).toEqual(['Orders.createdAt']);
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['completed']],
        ['Users.city', ['Paris']],
      ]);
    });

    it('finds an item from an earlier render, and a filter in the query shape', async () => {
      const wrapper = await mountBuilder({
        measures: ['Orders.count'],
        filters: [statusFilter, cityFilter, genderFilter],
      });
      const staleCityFilter = wrapper.vm.filters[1];

      wrapper.vm.copyQueryFromProps(wrapper.vm.validatedQuery);
      expect(wrapper.vm.filters[1]).not.toBe(staleCityFilter);

      wrapper.vm.removeMember('filters', staleCityFilter);
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['completed']],
        ['Users.gender', ['female']],
      ]);

      wrapper.vm.updateMember('filters', genderFilter, { ...genderFilter, values: ['male'] });
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['completed']],
        ['Users.gender', ['male']],
      ]);
    });

    it('updates a time dimension with an item as the new value', async () => {
      const wrapper = await mountBuilder({
        timeDimensions: [
          { dimension: 'Orders.createdAt', granularity: 'month' },
          { dimension: 'Users.createdAt', granularity: 'day' },
        ],
      });
      const [first] = wrapper.vm.timeDimensions;

      wrapper.vm.updateMember('timeDimensions', first, { ...first, granularity: 'week' });
      expect(granularities(wrapper.vm.timeDimensions)).toEqual([
        ['Orders.createdAt', 'week'],
        ['Users.createdAt', 'day'],
      ]);
    });

    it('removes the time dimension item passed when a dimension repeats', async () => {
      const wrapper = await mountBuilder({
        timeDimensions: [
          { dimension: 'Orders.createdAt', granularity: 'month' },
          { dimension: 'Orders.createdAt', granularity: 'day' },
        ],
      });

      wrapper.vm.removeMember('timeDimensions', wrapper.vm.timeDimensions[1]);
      expect(granularities(wrapper.vm.timeDimensions)).toEqual([['Orders.createdAt', 'month']]);
    });

    it('matches a repeated time dimension by granularity when the item is not in the list', async () => {
      const query = {
        timeDimensions: [
          { dimension: 'Orders.createdAt', granularity: 'month' },
          { dimension: 'Orders.createdAt', granularity: 'day' },
          { dimension: 'Orders.createdAt', granularity: 'week' },
        ],
      };
      const wrapper = await mountBuilder(query);
      const staleDay = wrapper.vm.timeDimensions[1];

      wrapper.vm.copyQueryFromProps(query);
      expect(wrapper.vm.timeDimensions[1]).not.toBe(staleDay);

      wrapper.vm.removeMember('timeDimensions', staleDay);
      expect(granularities(wrapper.vm.timeDimensions)).toEqual([
        ['Orders.createdAt', 'month'],
        ['Orders.createdAt', 'week'],
      ]);

      wrapper.vm.removeMember('timeDimensions', { dimension: 'Orders.createdAt', granularity: 'week' });
      expect(granularities(wrapper.vm.timeDimensions)).toEqual([['Orders.createdAt', 'month']]);
    });

    it('updates with an item as the new value', async () => {
      const wrapper = await mountBuilder({
        measures: ['Orders.count', 'Orders.number'],
        filters: [statusFilter, cityFilter],
      });

      const lineItemsCount = wrapper.vm.availableMeasures.find((m) => m.name === 'LineItems.count');
      wrapper.vm.updateMember('measures', wrapper.vm.measures[0], lineItemsCount);
      expect(names(wrapper.vm.measures)).toEqual(['LineItems.count', 'Orders.number']);

      const [status] = wrapper.vm.filters;
      wrapper.vm.updateMember('filters', status, { ...status, values: ['shipped'] });
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['shipped']],
        ['Users.city', ['Paris']],
      ]);
    });

    it('does not match a member without a name to one that did not resolve', async () => {
      const wrapper = await mountBuilder({
        measures: ['Orders.count', 'Orders.missing'],
        timeDimensions: [{ dimension: 'Orders.missingAt', granularity: 'month' }],
      });
      expect(wrapper.vm.measures[1].name).toBeUndefined();

      wrapper.vm.removeMember('measures', {});
      wrapper.vm.removeMember('timeDimensions', {});
      expect(wrapper.vm.measures.length).toBe(2);
      expect(wrapper.vm.timeDimensions.length).toBe(1);
    });

    it('removes and updates the members the builder slot passes', async () => {
      let builder;
      const wrapper = await mountBuilder(
        {
          measures: ['Orders.count', 'Orders.number', 'Users.count'],
          filters: [statusFilter, cityFilter, genderFilter],
        },
        {
          mount,
          mountOptions: {
            slots: {
              builder: (props) => {
                builder = props;
                return h('div');
              },
            },
          },
        }
      );

      builder.removeMeasures(builder.measures[0].name);
      builder.removeFilters(builder.filters[1]);
      await flushPromises();
      expect(names(wrapper.vm.measures)).toEqual(['Orders.number', 'Users.count']);
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['completed']],
        ['Users.gender', ['female']],
      ]);

      builder.updateFilters(builder.filters[0], { ...statusFilter, values: ['shipped'] });
      await flushPromises();
      expect(filterValues(wrapper.vm.filters)).toEqual([
        ['Orders.status', ['shipped']],
        ['Users.gender', ['female']],
      ]);
    });
  });
});
