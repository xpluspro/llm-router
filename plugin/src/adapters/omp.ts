import { registerRouterExtension, type HostApi, type RouterPluginOptions } from "../adapter";

export default function ompRouterExtension(pi: HostApi, options: RouterPluginOptions = {}) {
  return registerRouterExtension(pi, options);
}

export { registerRouterExtension };
export type { HostApi, RouterPluginOptions };
