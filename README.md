# omp-smart-provider

An Oh My Pi extension that routes model requests through an ordered list of upstream providers inside the agent process. It retries on another channel if the first one fails before sending text, reasoning or a tool call. Long sessions can stay on a healthy backup to reuse its prompt cache.

Install the extension from `smart-provider/`, configure the channels and select `router/<logical-model>` in omp. Use `/router-status` to inspect cooldowns and session bindings. [Installation and routing guide](smart-provider/README.md)
