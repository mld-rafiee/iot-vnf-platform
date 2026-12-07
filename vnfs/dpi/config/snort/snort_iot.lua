---------------------------------------------------------------------------
-- Snort 3 configuration for the DPI VNF (IDS mode on the pod interface).
--
-- It starts from the configuration that ships with Snort 3 (all default
-- inspectors) and changes only what this testbed needs:
--   * HOME_NET is the Kubernetes pod network (Calico default pool)
--   * the rules come from one file, built at image build time from the
--     Snort Community ruleset plus rules/iot.rules
--   * alerts are written as JSON lines (alert_json.txt in the log directory)
--     so the VNF process can turn them into Prometheus metrics
--
-- Includes are resolved relative to the including file, so the shipped
-- snort.lua finds its own snort_defaults.lua.
---------------------------------------------------------------------------
include '/usr/local/etc/snort/snort.lua'

default_variables.nets.HOME_NET = '192.168.0.0/16'
default_variables.nets.EXTERNAL_NET = 'any'

ips =
{
    enable_builtin_rules = true,
    include = '/etc/snort/rules/all.rules',
    variables = default_variables
}

alert_json =
{
    file = true,
    limit = 100,   -- MB: the file rolls over at this size; old files are cleaned up by the DPI forwarder
    fields = 'timestamp sid gid rev msg class priority proto src_ap dst_ap action'
}
