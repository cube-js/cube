import { ScaffoldingTemplate, SchemaFormat } from '../../src/scaffolding/ScaffoldingTemplate';

const driver = { quoteIdentifier: (name: string) => `"${name}"` };

describe.each([SchemaFormat.JavaScript, SchemaFormat.Yaml])('scaffolding name collisions (%s)', (format) => {
  it('reports both tables when they resolve to the same generated name', () => {
    const template = new ScaffoldingTemplate({
      public: { 'foo-bar': [], foo_bar: [], orders: [] },
    }, driver, { format, snakeCase: false });

    expect(() => template.generateFilesByTableNames(['public.foo-bar', 'public.foo_bar']))
      .toThrow(/public\.foo-bar.*public\.foo_bar.*FooBar/);
  });

  it('generates one file per table when names are distinct', () => {
    const template = new ScaffoldingTemplate({
      public: { 'foo-bar': [], orders: [] },
    }, driver, { format, snakeCase: false });

    expect(template.generateFilesByTableNames(['public.foo-bar', 'public.orders'])
      .map(({ fileName }) => fileName.split('.')[0])).toEqual(['FooBar', 'Orders']);
  });
});
