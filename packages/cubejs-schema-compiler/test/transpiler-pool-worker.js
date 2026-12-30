// Runs the transpiler worker for transpiler-pool.js, in a thread that outlives a compile
const workerpool = require('workerpool');

const startWorker = workerpool.worker;

let methods = {};
let currentPoolId = null;

// The transpiler worker registers its methods with this when it's loaded
workerpool.worker = (workerMethods) => {
  methods = workerMethods;
};

startWorker({
  runTranspiler: (script, poolId, method, params) => {
    if (poolId !== currentPoolId) {
      // Its error reporter drops an error it has seen before, so an error of the previous compile would
      // hide the same one in this compile. Babel and the other modules stay loaded.
      delete require.cache[require.resolve(script)];
      // eslint-disable-next-line global-require,import/no-dynamic-require
      require(script);
      currentPoolId = poolId;
    }

    return methods[method](...params);
  },
});
