"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.configureCreateCommand = configureCreateCommand;
const fs_extra_1 = __importDefault(require("fs-extra"));
const chalk_1 = __importDefault(require("chalk"));
const inquirer_1 = __importDefault(require("inquirer"));
const path_1 = __importDefault(require("path"));
const crypto_1 = __importDefault(require("crypto"));
const shared_1 = require("@cubejs-backend/shared");
const utils_1 = require("../utils");
const templates_1 = __importDefault(require("../templates"));
// @todo There is another function with similar name inside utils, but without analytics
const logStage = (stage) => {
    console.log(`- ${stage}`);
};
const create = async (projectName, options) => {
    const createAppOptions = { projectName, dbType: options.dbType, template: 'docker' };
    (0, utils_1.event)({
        event: 'Create App',
        ...createAppOptions,
    });
    if (await fs_extra_1.default.pathExists(projectName)) {
        await (0, utils_1.displayError)(`We cannot create a project called ${chalk_1.default.green(projectName)}: directory already exist.\n`, createAppOptions);
    }
    const templateConfig = templates_1.default.docker;
    await fs_extra_1.default.ensureDir(projectName);
    process.chdir(projectName);
    const cliManifest = (0, utils_1.loadCliManifest)();
    logStage('Creating project structure');
    await (0, utils_1.writePackageJson)({
        name: projectName,
        version: '0.0.1',
        private: true,
        scripts: templateConfig.scripts,
        template: 'docker',
        templateVersion: cliManifest.version,
    });
    // The official Docker image bundles the Cube packages and docker-compose masks
    // node_modules/@cubejs-backend/, so these are only installed for local tooling.
    logStage('Installing server dependencies');
    await (0, utils_1.npmInstallDev)(['@cubejs-backend/server']);
    if (!options.dbType) {
        const Drivers = (0, shared_1.requireFromPackage)('@cubejs-backend/server-core/dist/src/core/DriverDependencies.js');
        const prompt = await inquirer_1.default.prompt([{
                type: 'list',
                name: 'dbType',
                message: 'Select database',
                choices: Object.keys(Drivers)
            }]);
        options.dbType = prompt.dbType;
    }
    logStage('Installing DB driver dependencies');
    const CubejsServer = (0, shared_1.requireFromPackage)('@cubejs-backend/server');
    const driverPackageName = CubejsServer.driverDependencies(options.dbType);
    if (!driverPackageName) {
        await (0, utils_1.displayError)(`Unsupported db type: ${chalk_1.default.green(options.dbType)}`, createAppOptions);
    }
    await (0, utils_1.npmInstallDev)([driverPackageName]);
    if (driverPackageName === '@cubejs-backend/jdbc-driver') {
        logStage('Installing JDBC dependencies');
        // eslint-disable-next-line import/no-dynamic-require,global-require,@typescript-eslint/no-var-requires
        const JDBCDriver = require(path_1.default.join(process.cwd(), 'node_modules', '@cubejs-backend', 'jdbc-driver'));
        const { jdbcDriver } = await inquirer_1.default.prompt([{
                type: 'list',
                name: 'jdbcDriver',
                message: 'Select JDBC driver',
                choices: JDBCDriver.getSupportedDrivers(),
            }]);
        const dbTypeDescription = JDBCDriver.dbTypeDescription(jdbcDriver);
        if (!dbTypeDescription) {
            await (0, utils_1.displayError)(`Unsupported JDBC driver: ${chalk_1.default.green(jdbcDriver)}`, createAppOptions);
        }
        const newPackageJson = await fs_extra_1.default.readJson('package.json');
        if (dbTypeDescription.mavenDependency) {
            newPackageJson.java = {
                dependencies: [dbTypeDescription.mavenDependency]
            };
        }
        newPackageJson.scripts = newPackageJson.scripts || {};
        newPackageJson.scripts.install = './node_modules/.bin/node-java-maven';
        await (0, utils_1.writePackageJson)(newPackageJson);
        await (0, utils_1.executeCommand)('npm', ['install']);
    }
    logStage('Writing files from template');
    const driverClass = (0, shared_1.requireFromPackage)(driverPackageName);
    const driverPackageManifest = await (0, shared_1.requirePackageManifest)(driverPackageName);
    const serverCorePackageManifest = await (0, shared_1.requirePackageManifest)('@cubejs-backend/server-core');
    const serverPackageManifest = await (0, shared_1.requirePackageManifest)('@cubejs-backend/server');
    const dockerVersion = (0, utils_1.findMaxVersion)([
        serverPackageManifest.version,
        serverCorePackageManifest.version,
        driverPackageManifest.version
    ]);
    const env = {
        dbType: options.dbType,
        apiSecret: crypto_1.default.randomBytes(64).toString('hex'),
        dockerVersion: `v${dockerVersion.version}`,
        driverEnvVariables: driverClass.driverEnvVariables && driverClass.driverEnvVariables()
    };
    await Promise.all(Object.keys(templateConfig.files).map(async (fileName) => {
        await fs_extra_1.default.ensureDir(path_1.default.dirname(fileName));
        await fs_extra_1.default.writeFile(fileName, templateConfig.files[fileName](env));
    }));
    await (0, utils_1.event)({
        event: 'Create App Success',
        projectName,
        dbType: options.dbType
    });
    logStage(`${chalk_1.default.green(projectName)} app has been created 🎉`);
    console.log();
    console.log('📊 Next step: run dev server');
    console.log();
    console.log(`     $ cd ${projectName}`);
    console.log('     $ npm run dev');
    console.log();
};
function configureCreateCommand(program) {
    program
        .command('create <name>')
        .option('-d, --db-type <db-type>', 'Preconfigure for selected database.\n\t\t\t     ' +
        'Options: postgres, mysql, mongobi, athena, redshift, bigquery, mssql, clickhouse, snowflake, presto, questdb, materialize, firebolt')
        .description('Create new Cube app')
        .action((projectName, options) => create(projectName, options)
        .catch(e => (0, utils_1.displayError)(e.stack || e, { projectName, dbType: options.dbType })))
        .on('--help', () => {
        console.log('');
        console.log('Examples:');
        console.log('');
        console.log('  $ cubejs create hello-world -d postgres');
    });
}
//# sourceMappingURL=create.js.map