"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.configureServerCommand = configureServerCommand;
const proxy_command_1 = require("./proxy-command");
const utils_1 = require("../utils");
async function configureServerCommand(program) {
    return (0, proxy_command_1.proxyCommand)(program, 'server')
        .catch(e => (0, utils_1.displayError)(e.stack || e));
}
//# sourceMappingURL=server.js.map