import { isFilePath, isSslKey } from '../src';

test('isFilePath', () => {
  expect(isFilePath('./file.path')).toBe(true);
  expect(isFilePath('../file.path')).toBe(true);
  expect(isFilePath(`-----BEGIN CERTIFICATE-----MIIDXDCCAkSgAwIBAgI-----END CERTIFICATE-----`)).toBe(false);
});

test('isSslKey', () => {
  expect(isSslKey(`-----BEGIN RSA PRIVATE KEY-----\nAbcDEF\n-----END RSA PRIVATE KEY-----`)).toBe(true);
  expect(isSslKey(`-----BEGIN EC PRIVATE KEY-----\nAbcDEF\n-----END EC PRIVATE KEY-----`)).toBe(true);
  expect(isSslKey(`-----BEGIN PRIVATE KEY-----\nAbcDEF\n-----END PRIVATE KEY-----`)).toBe(true);
  expect(isSslKey(`-----BEGIN ENCRYPTED PRIVATE KEY-----\nAbcDEF\n-----END ENCRYPTED PRIVATE KEY-----`)).toBe(true);
  expect(isSslKey(`-----BEGIN CERTIFICATE-----\nAbcDEF\n-----END CERTIFICATE-----`)).toBe(false);
  expect(isSslKey(`-----BEGIN PUBLIC KEY-----\nAbcDEF\n-----END PUBLIC KEY-----`)).toBe(false);
  expect(isSslKey(`-----BEGIN OPENSSH PRIVATE KEY-----\nAbcDEF\n-----END OPENSSH PRIVATE KEY-----`)).toBe(false);
  expect(isSslKey('./file.path')).toBe(false);
});
