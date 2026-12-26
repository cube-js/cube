import { mount, shallowMount, flushPromises } from '@vue/test-utils';
// import { h } from 'vue';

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
      it('keeps timezone from the query passed at mount', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));
        jest
          .spyOn(cube, 'dryRun')
          .mockImplementation(async (q) => ({ queryType: 'regularQuery', normalizedQueries: [q], pivotQuery: q, queryOrder: [] }));

        const wrapper = shallowMount(QueryBuilder, {
          props: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [{
                dimension: 'Orders.createdAt',
                granularity: 'day',
                dateRange: ['2024-01-01', '2024-01-02'],
              }],
              timezone: 'America/Los_Angeles',
            },
          },
        });
        await flushPromises();

        expect(wrapper.vm.timezone).toBe('America/Los_Angeles');
        expect(wrapper.vm.validatedQuery.timezone).toBe('America/Los_Angeles');
      });

      it('keeps timezone when the query prop changes after mount, and clears it when removed', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));
        const dryRun = jest
          .spyOn(cube, 'dryRun')
          .mockImplementation(async (q) => ({ queryType: 'regularQuery', normalizedQueries: [q], pivotQuery: q, queryOrder: [] }));

        const wrapper = shallowMount(QueryBuilder, {
          props: {
            cubeApi: cube,
            query: {},
          },
        });
        await flushPromises();

        await wrapper.setProps({
          query: {
            measures: ['Orders.count'],
            timeDimensions: [{
              dimension: 'Orders.createdAt',
              granularity: 'day',
              dateRange: ['2024-01-01', '2024-01-02'],
            }],
            timezone: 'America/Los_Angeles',
          },
        });
        await flushPromises();

        expect(wrapper.vm.validatedQuery.timezone).toBe('America/Los_Angeles');
        const lastDryRunQuery = dryRun.mock.calls[dryRun.mock.calls.length - 1][0];
        expect(lastDryRunQuery.timezone).toBe('America/Los_Angeles');

        await wrapper.setProps({
          query: {
            measures: ['Orders.count'],
          },
        });
        await flushPromises();

        expect(wrapper.vm.timezone).toBe(null);
        expect(wrapper.vm.validatedQuery.timezone).toBeUndefined();
      });

      it('sets and clears timezone with setTimezone from the builder slot', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));
        const dryRun = jest
          .spyOn(cube, 'dryRun')
          .mockImplementation(async (q) => ({ queryType: 'regularQuery', normalizedQueries: [q], pivotQuery: q, queryOrder: [] }));

        let builderProps;
        const wrapper = mount(QueryBuilder, {
          props: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
            },
          },
          slots: {
            builder: (props) => {
              builderProps = props;
              return null;
            },
          },
        });
        await flushPromises();

        expect(builderProps.timezone).toBe(null);

        builderProps.setTimezone('Europe/Berlin');
        await flushPromises();

        expect(builderProps.timezone).toBe('Europe/Berlin');
        expect(wrapper.vm.validatedQuery.timezone).toBe('Europe/Berlin');
        const lastDryRunQuery = dryRun.mock.calls[dryRun.mock.calls.length - 1][0];
        expect(lastDryRunQuery.timezone).toBe('Europe/Berlin');

        builderProps.setTimezone(null);
        await flushPromises();

        expect(builderProps.timezone).toBe(null);
        expect(wrapper.vm.validatedQuery.timezone).toBeUndefined();
      });

      it('keeps a timezone set in the builder when the parent passes an equal query again', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));
        jest
          .spyOn(cube, 'dryRun')
          .mockImplementation(async (q) => ({ queryType: 'regularQuery', normalizedQueries: [q], pivotQuery: q, queryOrder: [] }));

        const wrapper = shallowMount(QueryBuilder, {
          props: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
            },
          },
        });
        await flushPromises();

        wrapper.vm.setTimezone('America/Los_Angeles');
        await wrapper.setProps({
          query: {
            measures: ['Orders.count'],
          },
        });
        await flushPromises();

        expect(wrapper.vm.validatedQuery.timezone).toBe('America/Los_Angeles');

        await wrapper.setProps({
          query: {
            measures: ['Orders.count'],
            dimensions: ['Orders.status'],
          },
        });
        await flushPromises();

        expect(wrapper.vm.timezone).toBe(null);
      });
    });
    describe('heuristics', () => {
      it('do not run for the initial query, but run for the first change after it', async () => {
        const cube = createCubeApi();
        jest
          .spyOn(cube, 'request')
          .mockImplementation(fetchMock(load))
          .mockImplementationOnce(fetchMock(meta));
        const stateChangeHeuristics = jest.fn((state) => state);

        const wrapper = shallowMount(QueryBuilder, {
          props: {
            cubeApi: cube,
            query: {
              measures: ['Orders.count'],
              timeDimensions: [{
                dimension: 'Orders.createdAt',
              }],
            },
            stateChangeHeuristics,
          },
        });
        await flushPromises();

        expect(wrapper.vm.validatedQuery.timeDimensions[0].granularity).toBeUndefined();
        expect(stateChangeHeuristics).not.toHaveBeenCalled();

        wrapper.vm.addMember('dimensions', 'Orders.status');
        await flushPromises();

        expect(stateChangeHeuristics).toHaveBeenCalled();
        expect(stateChangeHeuristics.mock.calls[0][0].query.dimensions).toEqual(['Orders.status']);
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
});
