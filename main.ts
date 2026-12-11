// Entrypoint for the make.fun "Pump.fun 6h Paper Sprint: Free Entry Trading Bot Arena".
//
// The grader runs `node /bot/main.ts`. All trading logic lives in strategy.ts (the
// launch-flip rules and their tuned parameters); the protocol shim in
// vendor/makefun-bot.ts is the kit's sdk/ts/makefun-bot.ts, vendored byte for byte.
// This file only wires the two together with the default parameters.

import { runBot } from './vendor/makefun-bot.ts';
import { createStrategy, DEFAULT_PARAMS } from './strategy.ts';

await runBot(createStrategy(DEFAULT_PARAMS));
