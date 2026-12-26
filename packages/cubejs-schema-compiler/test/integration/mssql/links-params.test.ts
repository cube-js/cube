import { MssqlQuery } from '../../../src/adapter/MssqlQuery';
import { describeLinksParams } from '../utils/links-params';
import { dbRunner } from './MSSqlDbRunner';

describeLinksParams(dbRunner, MssqlQuery);
