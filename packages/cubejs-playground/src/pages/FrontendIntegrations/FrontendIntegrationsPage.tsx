import { useEffect, useMemo, useState } from 'react';
import cube, { Cube } from '@cubejs-client/core';
import { Card, Layout, Space, Tabs, Typography, Table, Col, Row } from 'antd';
import { CodeSnippet } from '../../atoms';
import { Content, Header } from '../components/Ui';
import { CopiableInput } from '../../components/CopiableInput';
import { useAppContext } from '../../hooks';
import {
  getEndpoints,
  graphqlCurl,
  pickSnippetQuery,
  PLACEHOLDER_TOKEN,
  restCurl,
} from './snippets';

const { Paragraph, Link, Title } = Typography;

export function FrontendIntegrationsPage() {
  const { playgroundContext } = useAppContext();
  const { basePath, cubejsToken } = playgroundContext;
  const token = cubejsToken || PLACEHOLDER_TOKEN;
  const { apiUrl, restUrl, graphqlUrl, wsUrl } = getEndpoints(
    window.location.href.split('#')[0],
    basePath
  );

  const [cubes, setCubes] = useState<Cube[] | null>(null);

  useEffect(() => {
    if (!cubejsToken) {
      return undefined;
    }

    let cancelled = false;

    cube(cubejsToken, { apiUrl })
      .meta()
      .then((meta) => {
        if (!cancelled) {
          setCubes(meta.meta.cubes);
        }
      })
      // The snippets keep the placeholder member when the model can't be loaded
      .catch(() => undefined);

    return () => {
      cancelled = true;
    };
  }, [cubejsToken, apiUrl]);

  const query = useMemo(() => pickSnippetQuery(cubes), [cubes]);
  const queryJson = JSON.stringify(query, null, 2);

  const dataSource = [
    {
      key: '1',
      name: 'REST API Endpoint',
      url: restUrl,
      docsUrl: 'https://docs.cube.dev/reference/core-data-apis/rest-api',
    },
    {
      key: '2',
      name: 'Websockets Endpoint',
      url: wsUrl,
      docsUrl: 'https://docs.cube.dev/recipes/core-data-api/real-time-data-fetch',
    },
    {
      key: '3',
      name: 'GraphQL Endpoint',
      url: graphqlUrl,
      docsUrl: 'https://docs.cube.dev/reference/core-data-apis/graphql-api',
    },
  ];
  
  const columns = [
    {
      title: 'Name',
      dataIndex: 'name',
      key: 'name',
    },
    {
      title: 'URL',
      dataIndex: 'url',
      key: 'url',
      render: (text) => <CopiableInput wrapperStyle={{ margin: 0 }} value={text} />
    },
    {
      title: 'Docs',
      dataIndex: 'docsUrl',
      key: 'docsUrl',
      render: (text) => <a href={text} target="_blank" rel="noreferrer">Docs</a>
    }
  ];

  return (
    <Layout>
      <Header>
        <Title>Frontend Integrations</Title>
      </Header>

      <Content>
        <Row gutter={48}>
          <Col span={12}>
            <Paragraph>
              You can refer to Cube docs to learn more about{' '}
              <Link href="https://docs.cube.dev/reference/core-data-apis/rest-api" target="_blank">
                REST
              </Link>
              ,{' '}
              <Link href="https://docs.cube.dev/reference/core-data-apis/graphql-api" target="_blank">
                GraphQL
              </Link>{' '}
              APIs and{' '}
              <Link
                href="https://docs.cube.dev/reference/javascript-sdk"
                target="_blank"
              >
                integration with frontend frameworks
              </Link>
              .
            </Paragraph>
            <Paragraph>
              <Table dataSource={dataSource} columns={columns} pagination={false} showHeader={false} />
            </Paragraph>
          </Col>
          <Col span={12}>
            {/* Zero intrinsic width keeps a long token from widening the page; the snippets scroll instead */}
            <div style={{ width: 0, minWidth: '100%' }}>
              <Tabs defaultActiveKey="1" size="small">
                <Tabs.TabPane key="terminal" tab="Terminal">
                  <Space direction="vertical" size="large" style={{ width: '100%' }}>
                    <Card>
                      <Paragraph>REST API</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={restCurl({ token, restUrl, query })}
                      />
                    </Card>

                    <Card>
                      <Paragraph>GraphQL API</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={graphqlCurl({ token, graphqlUrl, query })}
                      />
                    </Card>
                  </Space>
                </Tabs.TabPane>

                <Tabs.TabPane key="vanilla-js" tab="Vanilla JS">
                  <Space direction="vertical" size="large" style={{ width: '100%' }}>
                    <div>
                      <Paragraph>Init Cube API</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={`import cube from '@cubejs-client/core';
const cubeApi = cube(
  '${token}',
  { apiUrl: '${apiUrl}' }
);`}
                      />
                    </div>

                    <div>
                      <Paragraph>Get the result set</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={`const resultSet = await cubeApi.load(${queryJson});`}
                      />
                    </div>
                  </Space>
                </Tabs.TabPane>

                <Tabs.TabPane key="react" tab="React">
                  <Space direction="vertical" size="large" style={{ width: '100%' }}>
                    <div>
                      <Paragraph>Init Cube API</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={`import cube from '@cubejs-client/core';
const cubeApi = cube(
  '${token}',
  { apiUrl: '${apiUrl}' }
);`}
                      />
                    </div>

                    <div>
                      <Paragraph>Declare CubeProvider</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={`import { CubeProvider } from '@cubejs-client/react';
// ...
<CubeProvider cubeApi={cubeApi}>...`}
                      />
                    </div>

                    <div>
                      <Paragraph>Get the result set</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={`import { useCubeQuery } from '@cubejs-client/react';
// ...
const { resultSet, isLoading, error, progress } = useCubeQuery(${queryJson});`}
                      />
                    </div>
                  </Space>
                </Tabs.TabPane>

                <Tabs.TabPane key="angular" tab="Angular">
                  <Space direction="vertical" size="large" style={{ width: '100%' }}>
                    <div>
                      <Paragraph>Set Cube options</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={`const cubejsOptions = {
  token: '${token}',
  options: { apiUrl: '${apiUrl}' }
};`}
                      />
                    </div>

                    <Paragraph>
                      You can find full Angular tutorial and examples in{' '}
                      <Link
                        href="https://docs.cube.dev/reference/javascript-sdk/angular"
                        target="_blank"
                      >
                        this documentation guide
                      </Link>
                      .
                    </Paragraph>
                  </Space>
                </Tabs.TabPane>

                <Tabs.TabPane key="vue" tab="Vue">
                  <Space direction="vertical" size="large" style={{ width: '100%' }}>
                    <div>
                      <Paragraph>Init Cube API</Paragraph>

                      <CodeSnippet
                        theme="light"
                        code={`import cube from '@cubejs-client/core';
const cubeApi = cube(
  '${token}',
  { apiUrl: '${apiUrl}' }
);`}
                      />
                    </div>

                    <Paragraph>
                      You can find full Vue tutorial and examples in{' '}
                      <Link
                        href="https://docs.cube.dev/reference/javascript-sdk/vue"
                        target="_blank"
                      >
                        this documentation guide
                      </Link>
                      .
                    </Paragraph>
                  </Space>
                </Tabs.TabPane>
              </Tabs>
            </div>
          </Col>
        </Row>
      </Content>
    </Layout>
  );
}
