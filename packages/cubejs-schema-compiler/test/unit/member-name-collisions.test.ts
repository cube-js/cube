import { prepareYamlCompiler } from './PrepareCompiler';

const cubeYaml = (name: string, members: string) => `
  - name: ${name}
    sql_table: ${name}_tbl
${members}`;

async function compileWarnings(...cubes: string[]): Promise<string[]> {
  const logs: string[] = [];
  const { compiler } = prepareYamlCompiler(`cubes:${cubes.join('')}`, {
    errorReport: { logger: (msg: string) => logs.push(msg) },
  });
  await compiler.compile();
  return logs;
}

describe('Member name collisions within a cube', () => {
  it('warns of measures with the same SQL alias', async () => {
    const warnings = await compileWarnings(cubeYaml('orders_a', `
    measures:
      - name: fooBar
        sql: x
        type: sum
      - name: foo_bar
        sql: y
        type: sum
`));

    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain('Cube \'orders_a\'');
    expect(warnings[0]).toContain('measure \'fooBar\'');
    expect(warnings[0]).toContain('measure \'foo_bar\'');
    expect(warnings[0]).toContain('same SQL alias \'orders_a__foo_bar\'');
    expect(warnings[0]).toContain('Consider renaming');
  });

  it('warns of a dimension and a measure with the same SQL alias', async () => {
    const warnings = await compileWarnings(cubeYaml('orders_a', `
    measures:
      - name: dim_foo_bar
        sql: x
        type: sum
    dimensions:
      - name: dimFooBar
        sql: y
        type: string
`));

    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain('measure \'dim_foo_bar\'');
    expect(warnings[0]).toContain('dimension \'dimFooBar\'');
    expect(warnings[0]).toContain('same SQL alias \'orders_a__dim_foo_bar\'');
  });

  it('does not warn of a segment and a measure with the same SQL alias: a segment is never a column', async () => {
    const warnings = await compileWarnings(cubeYaml('orders_c', `
    measures:
      - name: foo_bar
        sql: x
        type: sum
    segments:
      - name: fooBar
        sql: x > 0
`));

    expect(warnings).toHaveLength(0);
  });

  it('warns of a segment and a measure whose names differ only in case', async () => {
    const warnings = await compileWarnings(cubeYaml('orders_c', `
    measures:
      - name: big
        sql: x
        type: sum
    segments:
      - name: Big
        sql: x > 100
`));

    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain('same name ignoring case');
  });

  it('warns of members whose names differ only in case, for the SQL API', async () => {
    const warnings = await compileWarnings(cubeYaml('orders_b', `
    measures:
      - name: Amount
        sql: x
        type: sum
      - name: amount
        sql: y
        type: sum
`));

    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain('measure \'Amount\'');
    expect(warnings[0]).toContain('measure \'amount\'');
    expect(warnings[0]).toContain('same name ignoring case');
    expect(warnings[0]).toContain('SQL API');
  });

  it('warns of revenue and Revenue although their SQL aliases differ', async () => {
    const warnings = await compileWarnings(cubeYaml('orders_b', `
    measures:
      - name: revenue
        sql: x
        type: sum
    dimensions:
      - name: Revenue
        sql: y
        type: number
`));

    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain('same name ignoring case');
    expect(warnings[0]).not.toContain('same SQL alias');
  });

  it('does not warn of distinct names', async () => {
    const warnings = await compileWarnings(cubeYaml('orders_a', `
    measures:
      - name: total_amount
        sql: x
        type: sum
      - name: count
        type: count
    dimensions:
      - name: status
        sql: y
        type: string
`));

    expect(warnings).toEqual([]);
  });

  it('does not warn of the same names in different cubes', async () => {
    const members = `
    measures:
      - name: fooBar
        sql: x
        type: sum
    dimensions:
      - name: foo_baz
        sql: y
        type: string
`;
    const warnings = await compileWarnings(cubeYaml('orders_a', members), cubeYaml('orders_b', members));

    expect(warnings).toEqual([]);
  });
});
