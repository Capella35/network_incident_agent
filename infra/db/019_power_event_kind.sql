-- Milestone 15 Step 3: a power event is a dying gasp or a "running on battery" alarm (a site with a
-- battery that lost its mains; some lost, some false). SYNTHETIC. Earlier rows are all gasps.
\set ON_ERROR_STOP on

ALTER TABLE power_events ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'dying_gasp'
    CHECK (kind IN ('dying_gasp', 'on_battery'));  -- common.power.PowerKind

COMMENT ON TABLE power_events IS
    'SYNTHETIC dying gasps and battery alarms written by the fault injector (some lost, some false); operational data, not ground truth.';
