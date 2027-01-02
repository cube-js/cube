import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { describeLinksParams } from '../utils/links-params';
import { dbRunner } from './PostgresDBRunner';

describeLinksParams(dbRunner, PostgresQuery);
