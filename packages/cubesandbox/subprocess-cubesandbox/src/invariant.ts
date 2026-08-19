/**
 * Package-owned invariant companion for `@deepseek-ai/dsh-subprocess-cubesandbox`.
 * @module @deepseek-ai/dsh-subprocess-cubesandbox/invariant
 */

/* jscpd:ignore-start */
import type { Context } from '@deepseek-ai/cordis'
import type { InvariantInstaller } from '@deepseek-ai/dsh-invariants'

const PACKAGE_NAME = '@deepseek-ai/dsh-subprocess-cubesandbox'

/** Cordis companion plugin name. */
export const name = 'subprocess-cubesandbox-invariant'
/** Service required before the companion can reserve package ownership. */
export const inject = ['invariants']

/**
 * No runtime invariant: managed processes and terminals are tracked by the
 * service itself and torn down on disposal, owning no state beyond the remote
 * sandbox they run in.
 */
const install: InvariantInstaller = () => {}

/**
 * Register this package's invariant companion.
 * @param ctx - Cordis context carrying the invariant service.
 * @returns the installed registration's disposer after setup succeeds.
 */
export const apply = (ctx: Context): Promise<() => void> =>
  Promise.resolve(ctx.invariants.register(PACKAGE_NAME, install))
/* jscpd:ignore-end */
