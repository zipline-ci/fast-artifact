const {spawnSync} = require('child_process')
process.exit(spawnSync('bash', [`${__dirname}/trial.sh`], {stdio: 'inherit'}).status ?? 1)
