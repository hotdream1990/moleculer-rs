// Ported from moleculerjs/moleculer src/metrics/constants.js

//! Names of the built-in metrics.

/// Number of requests.
pub const REQUEST_TOTAL: &str = "moleculer.request.total";
/// Number of active requests.
pub const REQUEST_ACTIVE: &str = "moleculer.request.active";
/// Number of request errors.
pub const REQUEST_ERROR_TOTAL: &str = "moleculer.request.error.total";
/// Request times in milliseconds.
pub const REQUEST_TIME: &str = "moleculer.request.time";
/// Number of requests by context level.
pub const REQUEST_LEVELS: &str = "moleculer.request.levels";
/// Number of received events.
pub const EVENT_RECEIVED_TOTAL: &str = "moleculer.event.received.total";
/// Number of active event executions.
pub const EVENT_RECEIVED_ACTIVE: &str = "moleculer.event.received.active";
/// Number of event execution errors.
pub const EVENT_RECEIVED_ERROR_TOTAL: &str = "moleculer.event.received.error.total";
/// Execution time of events in milliseconds.
pub const EVENT_RECEIVED_TIME: &str = "moleculer.event.received.time";

macro_rules! names {
    ($($(#[$doc:meta])* $id:ident = $name:literal;)*) => {
        $($(#[$doc])* pub const $id: &str = $name;)*
    };
}

names! {
    /// Number of active opened circuit breakers.
    CIRCUIT_BREAKER_OPENED_ACTIVE = "moleculer.circuit-breaker.opened.active";
    /// Number of opened circuit breakers.
    CIRCUIT_BREAKER_OPENED_TOTAL = "moleculer.circuit-breaker.opened.total";
    /// Number of active half-opened circuit breakers.
    CIRCUIT_BREAKER_HALF_OPENED_ACTIVE = "moleculer.circuit-breaker.half-opened.active";
    /// Number of fallbacked requests.
    REQUEST_FALLBACK_TOTAL = "moleculer.request.fallback.total";
    /// Action runs in a bulkhead.
    REQUEST_BULKHEAD_INFLIGHT = "moleculer.request.bulkhead.inflight";
    /// Action calls waiting in a bulkhead.
    REQUEST_BULKHEAD_QUEUE_SIZE = "moleculer.request.bulkhead.queue.size";
    /// Event handler runs in a bulkhead.
    EVENT_BULKHEAD_INFLIGHT = "moleculer.event.bulkhead.inflight";
    /// Events waiting in a bulkhead.
    EVENT_BULKHEAD_QUEUE_SIZE = "moleculer.event.bulkhead.queue.size";
    /// Number of retries.
    REQUEST_RETRY_ATTEMPTS_TOTAL = "moleculer.request.retry.attempts.total";
    /// Number of timed out requests.
    REQUEST_TIMEOUT_TOTAL = "moleculer.request.timeout.total";
    /// Number of emitted events.
    EVENT_EMIT_TOTAL = "moleculer.event.emit.total";
    /// Number of broadcast events.
    EVENT_BROADCAST_TOTAL = "moleculer.event.broadcast.total";
    /// Number of local broadcast events.
    EVENT_BROADCASTLOCAL_TOTAL = "moleculer.event.broadcast-local.total";
    /// Moleculer implementation type.
    NODE_TYPE = "moleculer.node.type";
    /// Moleculer version.
    NODE_VERSIONS_MOLECULER = "moleculer.node.versions.moleculer";
    /// Protocol version.
    NODE_VERSIONS_PROTOCOL = "moleculer.node.versions.protocol";
    /// Namespace of the broker.
    BROKER_NAMESPACE = "moleculer.broker.namespace";
    /// 1 while the broker runs.
    BROKER_STARTED = "moleculer.broker.started";
    /// Number of local services.
    BROKER_LOCAL_SERVICES_TOTAL = "moleculer.broker.local.services.total";
    /// Number of middlewares.
    BROKER_MIDDLEWARES_TOTAL = "moleculer.broker.middlewares.total";
    /// Number of known nodes.
    REGISTRY_NODES_TOTAL = "moleculer.registry.nodes.total";
    /// Number of online nodes.
    REGISTRY_NODES_ONLINE_TOTAL = "moleculer.registry.nodes.online.total";
    /// Number of registered services.
    REGISTRY_SERVICES_TOTAL = "moleculer.registry.services.total";
    /// Endpoints per service.
    REGISTRY_SERVICE_ENDPOINTS_TOTAL = "moleculer.registry.service.endpoints.total";
    /// Number of registered actions.
    REGISTRY_ACTIONS_TOTAL = "moleculer.registry.actions.total";
    /// Endpoints per action.
    REGISTRY_ACTION_ENDPOINTS_TOTAL = "moleculer.registry.action.endpoints.total";
    /// Number of registered events.
    REGISTRY_EVENTS_TOTAL = "moleculer.registry.events.total";
    /// Endpoints per event.
    REGISTRY_EVENT_ENDPOINTS_TOTAL = "moleculer.registry.event.endpoints.total";
    /// Published packets by type.
    TRANSIT_PUBLISH_TOTAL = "moleculer.transit.publish.total";
    /// Received packets by type.
    TRANSIT_RECEIVE_TOTAL = "moleculer.transit.receive.total";
    /// Requests waiting for a response.
    TRANSIT_REQUESTS_ACTIVE = "moleculer.transit.requests.active";
    /// Streams in flight.
    TRANSIT_STREAMS_SEND_ACTIVE = "moleculer.transit.streams.send.active";
    /// 1 when transit is ready.
    TRANSIT_READY = "moleculer.transit.ready";
    /// 1 when the transporter is connected.
    TRANSIT_CONNECTED = "moleculer.transit.connected";
    /// Ping round trip time to a node in milliseconds.
    TRANSIT_PONG_TIME = "moleculer.transit.pong.time";
    /// Clock difference to a node in milliseconds.
    TRANSIT_PONG_SYSTIME_DIFF = "moleculer.transit.pong.systime-diff";
    /// Responses that no request waited for.
    TRANSIT_ORPHAN_RESPONSE_TOTAL = "moleculer.transit.orphan.response.total";
    /// Packets sent.
    TRANSPORTER_PACKETS_SENT_TOTAL = "moleculer.transporter.packets.sent.total";
    /// Bytes sent.
    TRANSPORTER_PACKETS_SENT_BYTES = "moleculer.transporter.packets.sent.bytes";
    /// Packets received.
    TRANSPORTER_PACKETS_RECEIVED_TOTAL = "moleculer.transporter.packets.received.total";
    /// Bytes received.
    TRANSPORTER_PACKETS_RECEIVED_BYTES = "moleculer.transporter.packets.received.bytes";
}

names! {
    /// Process arguments.
    PROCESS_ARGUMENTS = "process.arguments";
    /// Process PID.
    PROCESS_PID = "process.pid";
    /// Parent process PID.
    PROCESS_PPID = "process.ppid";
    /// Resident set size in bytes.
    PROCESS_MEMORY_RSS = "process.memory.rss";
    /// Process uptime in seconds.
    PROCESS_UPTIME = "process.uptime";
    /// Free memory in bytes.
    OS_MEMORY_FREE = "os.memory.free";
    /// Used memory in bytes.
    OS_MEMORY_USED = "os.memory.used";
    /// Total memory in bytes.
    OS_MEMORY_TOTAL = "os.memory.total";
    /// OS uptime in seconds.
    OS_UPTIME = "os.uptime";
    /// OS type.
    OS_TYPE = "os.type";
    /// OS release.
    OS_RELEASE = "os.release";
    /// Hostname.
    OS_HOSTNAME = "os.hostname";
    /// CPU architecture.
    OS_ARCH = "os.arch";
    /// OS platform.
    OS_PLATFORM = "os.platform";
    /// User ID.
    OS_USER_UID = "os.user.uid";
    /// Group ID.
    OS_USER_GID = "os.user.gid";
    /// User name.
    OS_USER_USERNAME = "os.user.username";
    /// Home directory.
    OS_USER_HOMEDIR = "os.user.homedir";
    /// Current time in Unix milliseconds.
    OS_DATETIME_UNIX = "os.datetime.unix";
    /// Current time as ISO string.
    OS_DATETIME_ISO = "os.datetime.iso";
    /// Current time as UTC string.
    OS_DATETIME_UTC = "os.datetime.utc";
    /// Load average over 1 minute.
    OS_CPU_LOAD_1 = "os.cpu.load.1";
    /// Load average over 5 minutes.
    OS_CPU_LOAD_5 = "os.cpu.load.5";
    /// Load average over 15 minutes.
    OS_CPU_LOAD_15 = "os.cpu.load.15";
    /// CPU utilization in percent.
    OS_CPU_UTILIZATION = "os.cpu.utilization";
    /// CPU user time in ms.
    OS_CPU_USER = "os.cpu.user";
    /// CPU system time in ms.
    OS_CPU_SYSTEM = "os.cpu.system";
    /// Number of CPUs.
    OS_CPU_TOTAL = "os.cpu.total";
}

names! {
    /// Number of cache gets.
    CACHER_GET_TOTAL = "moleculer.cacher.get.total";
    /// Time of cache gets in milliseconds.
    CACHER_GET_TIME = "moleculer.cacher.get.time";
    /// Number of cache gets that found a value.
    CACHER_FOUND_TOTAL = "moleculer.cacher.found.total";
    /// Number of cache sets.
    CACHER_SET_TOTAL = "moleculer.cacher.set.total";
    /// Time of cache sets in milliseconds.
    CACHER_SET_TIME = "moleculer.cacher.set.time";
    /// Number of cache deletes.
    CACHER_DEL_TOTAL = "moleculer.cacher.del.total";
    /// Time of cache deletes in milliseconds.
    CACHER_DEL_TIME = "moleculer.cacher.del.time";
    /// Number of cache cleans.
    CACHER_CLEAN_TOTAL = "moleculer.cacher.clean.total";
    /// Time of cache cleans in milliseconds.
    CACHER_CLEAN_TIME = "moleculer.cacher.clean.time";
    /// Number of expired entries found in the cache.
    CACHER_EXPIRED_TOTAL = "moleculer.cacher.expired.total";
}
