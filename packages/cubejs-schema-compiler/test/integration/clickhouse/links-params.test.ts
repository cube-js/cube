import { ClickHouseQuery } from '../../../src/adapter/ClickHouseQuery';
import { describeLinksParams } from '../utils/links-params';
import { ClickHouseDbRunner } from './ClickHouseDbRunner';

describeLinksParams(new ClickHouseDbRunner(), ClickHouseQuery);
