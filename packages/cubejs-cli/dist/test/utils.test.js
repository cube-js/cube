"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const utils_1 = require("../src/utils");
test('findMaxVersion', () => {
    expect((0, utils_1.findMaxVersion)(['0.21.2', '0.22.3']).version).toBe('0.22.3');
    expect((0, utils_1.findMaxVersion)(['0.22.3', '0.21.2']).version).toBe('0.22.3');
});
//# sourceMappingURL=utils.test.js.map