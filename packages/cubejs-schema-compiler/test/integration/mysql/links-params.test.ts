import { MysqlQuery } from '../../../src/adapter/MysqlQuery';
import { describeLinksParams } from '../utils/links-params';
import { MySqlDbRunner } from './MySqlDbRunner';

describeLinksParams(new MySqlDbRunner(), MysqlQuery);
