/* eslint-disable camelcase */
import fs from 'fs-extra';
import path from 'path';
import * as YAML from 'yaml';

import type { Fixture } from '../types/Fixture';
import { GOOGLE_CREDENTIALS_FILE } from './getGoogleCredentialsPath';

/**
 * Returns docker compose file by data source type.
 */
export function getComposePath(type: string, fixture: Fixture, isLocal: boolean): [path: string, file: string] {
  const _path = path.resolve(process.cwd(), './.temp');
  const _file = `${type}-compose.yaml`;

  const depends_on = ['store'];
  if (fixture.cube.depends_on) {
    depends_on.concat(fixture.cube.depends_on);
  }

  const links = ['store'];
  if (fixture.cube.links) {
    depends_on.concat(fixture.cube.links);
  }

  const cubestoreVersion = process.env.DRIVERS_TESTS_CUBESTORE_VERSION
    || (process.arch === 'arm64' ? 'arm64v8' : 'latest');

  const googleCredentials = fixture.cube.environment.GOOGLE_APPLICATION_CREDENTIALS;
  const volumes = [
    './cube.js:/cube/conf/cube.js',
    './package.json:/cube/conf/package.json',
    './model/ecommerce.yaml:/cube/conf/model/ecommerce.yaml',
    ...(googleCredentials ? [`./${GOOGLE_CREDENTIALS_FILE}:${googleCredentials}`] : []),
  ];
  const compose: any = {
    version: '2.2',
    services: {
      ...(!isLocal ? {
        cube: {
          ...fixture.cube,
          container_name: 'cube',
          image: 'cubejs/cube:testing-drivers',
          depends_on,
          links,
          volumes,
          restart: 'always',
        }
      } : {}),
      store: {
        container_name: 'store',
        image: `cubejs/cubestore:${cubestoreVersion}`,
        ports: ['3030'],
        restart: 'always',
      }
    }
  };

  if (fixture.data) {
    compose.services.data = {
      ...fixture.data,
      container_name: 'data',
    };
  }

  // Multi-container backends (e.g. Pinot) declare their data-plane services here.
  if (fixture.services) {
    Object.keys(fixture.services).forEach((name) => {
      compose.services[name] = {
        ...fixture.services![name],
        container_name: name,
      };
    });
  }

  fs.writeFileSync(
    path.resolve(_path, _file),
    YAML.stringify(compose),
  );
  return [_path, _file];
}
