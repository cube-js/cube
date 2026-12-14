import { useEffect, useState } from 'react';
import { Card, Layout, Space, Tabs, Typography, Table, Col, Row } from 'antd';
import { CodeSnippet } from '../../atoms';
import { Content, Header } from '../components/Ui';
import { CopiableInput } from '../../components/CopiableInput';
import { useAppContext, useCubejsApi } from '../../hooks';
import { getPlaygroundEndpoints } from '../../shared/api-endpoints';
import {
  graphqlCurl,
  initCubeApi,
  loadResultSet,
  pickSnippetQuery,
  PLACEHOLDER_TOKEN,
  reactResultSet,
  restCurl,
  SnippetQuery,
} from './snippets';

const { Paragraph, Link, Title } = Typography;

export function FrontendIntegrationsPage() {
  const { playgroundContext } = useAppContext();
  const { basePath, cubejsToken } = playgroundContext;
  const token = cubejsToken || PLACEHOLDER_TOKEN;
  const { apiUrl, restUrl, graphqlUrl, wsUrl } = getPlaygroundEndpoints(window.location.href, basePath);
  const cubeApi = useCubejsApi(apiUrl, cubejsToken || null);

  const [query, setQuery] = useState<SnippetQuery>(() => pickSnippetQuery(null));

  useEffect(() => {
    if (!cubeApi) {
      return undefined;
    }

    let cancelled = false;

    cubeApi
      .meta()
      .then((meta) => {
        if (!cancelled) {
          setQuery(pickSnippetQuery(meta.meta.cubes));
        }
      })
      // The snippets keep the placeholder member when the model can't be loaded
      .catch(() => undefined);

    return () => {
      cancelled = true;
    };
  }, [cubeApi]);

  const initCode = initCubeApi({ token, apiUrl });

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
            <Tabs defaultActiveKey="terminal" size="small">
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
                      code={initCode}
                    />
                  </div>

                  <div>
                    <Paragraph>Get the result set</Paragraph>

                    <CodeSnippet
                      theme="light"
                      code={loadResultSet(query)}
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
                      code={initCode}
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
                      code={reactResultSet(query)}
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
                      code={initCode}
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
          </Col>
        </Row>
      </Content>
    </Layout>
  );
}
