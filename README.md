# BMW CarData Home Assistant Integration (HACS)

Custom Home Assistant integration for BMW CarData authentication using OAuth2 Device Code Flow.

This is an unofficial community integration, not affiliated with or endorsed by BMW.

## Availability

BMW's [official integration guide](https://bmw-cardata.bmwgroup.com/customer/public/api-documentation)
requires a vehicle assigned to a supported market (EU), an active vehicle SIM,
an active ConnectedDrive contract and a vehicle mapped to your account.
The HACS country list therefore covers the 27 EU member states. Availability in
other markets is not claimed; vehicle eligibility and fields still depend on BMW.
Home Assistant 2024.6.0 or newer is required.

## What this does

- Adds a Home Assistant config flow for BMW CarData.
- Asks the user for a BMW CarData **Client ID**.
- Requests a **device code** from BMW OAuth.
- Displays the **user code** and verification URL.
- Exchanges the authorized device code for BMW tokens and stores them in the config entry.
- Automatically refreshes expired/expiring access tokens using the refresh token.
- Creates sensors, binary sensors, and device trackers from incoming MQTT telematics.
- Adds Total Remaining Range from MQTT `vehicle.drivetrain.lastRemainingRange`:
  the vehicle's last reported combined electric + fuel range for plug-in hybrids.
  It remains unknown until BMW publishes the field and uses no extra REST calls.
- Optionally reads battery level, charging status and charging method through BMW CarData REST.
- Automatically reuses the newest compatible active REST container, or creates a
  minimal container when none is compatible. Existing containers are never changed or deleted.
- Sends no remote vehicle commands.

## Device overview

Each discovered BMW has its own device page, with vehicle readings, the optional
REST refresh button and diagnostics grouped together.

![BMW CarData device page showing vehicle sensors, REST refresh and diagnostics](custom_components/bmw_cardata/media/printscreencardata1.png)

## Install with HACS

1. In HACS, open **Integrations**.
2. Add this repository as a **Custom repository**.
3. Select category **Integration**.
4. Install **BMW CarData**.
5. Restart Home Assistant.

## Prerequisites

Before setting up the integration:

1. Follow the technical registration steps in the
   [CarData Customer Portal](https://bmw-cardata.bmwgroup.com/customer/public/api-documentation/Id-Technical-registration)
   to generate your **Client ID**.
2. Subscribe that Client ID to **CarData streaming** (`cardata:streaming:read`).
   Also subscribe to **CarData API** (`cardata:api:read`) if you want the REST battery
   and charging sensors, which are enabled by default in this integration.
3. In BMW's customer portal, click **Configure data stream**. This button becomes
   active after the streaming subscription succeeds. Subscribing alone is not
   enough: you must also configure the stream and select the attributes to receive.
4. Select the items below that BMW offers for your vehicle, save the selection,
   and check that the stream configuration status is **ready**. Configure each
   vehicle you want to use. To edit an existing stream, click **Change data selection**.
5. Continue with Home Assistant setup below. The integration obtains connection
   details from authorization and uses BMW's default host/port; you do not need to
   copy the portal's MQTT credentials or enter an individual vehicle topic.

### Items to enable in the BMW data stream

BMW's labels and available attributes vary by vehicle. Use these technical
descriptors where shown; unavailable items cannot be enabled.

| Item to enable | Technical descriptor / selection guidance |
| --- | --- |
| Mileage / odometer | `vehicle.vehicle.travelledDistance` |
| Fuel level | `vehicle.drivetrain.fuelSystem.level` |
| Remaining fuel | `vehicle.drivetrain.fuelSystem.remainingFuel` |
| Combined electric + fuel remaining range | `vehicle.drivetrain.lastRemainingRange` |
| Electric remaining range | `vehicle.drivetrain.electricEngine.kombiRemainingElectricRange` |
| Battery level | Battery state-of-charge attribute offered for your vehicle, for example `vehicle.drivetrain.batteryManagement.header` when it reports a numeric percentage |
| Maximum battery energy | `vehicle.drivetrain.batteryManagement.maxEnergy` |
| Charging activity | `vehicle.drivetrain.electricEngine.charging.status` (used by the MQTT Charging Active binary sensor, even with REST enabled) |
| Vehicle lock status | `vehicle.cabin.door.lock.status` |
| Door status | `vehicle.cabin.door.status` |
| Sunroof status | `vehicle.cabin.sunroof.status` |
| Sunroof tilt status | `vehicle.cabin.sunroof.tiltStatus` |
| Sunroof overall status | `vehicle.cabin.sunroof.overallStatus` |
| Current location (optional, for GPS tracker and coordinate sensors) | Enable both current-location latitude and longitude |

Select the battery state-of-charge and charging status attributes offered for
your vehicle. With REST enabled, Battery Level can also use MQTT; Charging Status
and Charging Method use the automatically selected or created REST container.

The wildcard MQTT topic `#` receives the vehicles and attributes already enabled
in BMW's portal; it does not enable additional data there. Sensors remain unknown
until BMW publishes their selected attributes, commonly after activity on the car.

## Setup in Home Assistant

1. Go to **Settings → Devices & Services → Add Integration**.
2. Search for **BMW CarData**.
3. Enter your Client ID. MQTT uses `#` automatically for all vehicles; no topic or
   container ID is required. REST sensors are enabled by default for new setups;
   disable them if you want MQTT only.
4. Follow the displayed authorization instructions (user code + URL).
5. Submit once authorized.

## Notes

- Each discovered VIN appears as a separate BMW device under the integration,
  with its sensors, GPS tracker and optional REST refresh button grouped together.
  Open the device and use the pencil icon to rename it (for example, "BMW i4").
  The default name is BMW followed by the VIN; no extra REST calls fetch model data.
- Everyday readings appear under Sensors with readable names, icons and units.
  Coordinates remain diagnostics and the REST refresh button is a configuration
  action, not a remote vehicle control. Mapped Vehicles is an integration-level
  diagnostic rather than belonging to any one car.
- After updating, restart Home Assistant to associate existing entities with their
  vehicles. Existing entity IDs, custom names and sensor values are preserved.
  Car Locked retains its existing meaning: `on` means locked.
- MQTT entities remain unknown until their values arrive through the stream.
- Optional REST sensors fetch a startup snapshot, then refresh every two hours.
- You must subscribe your client to `cardata:streaming:read` before authorizing.

## MQTT streaming

The integration uses MQTT for its sensors, with optional REST readings for battery
level and charging:

1. Open integration options in Home Assistant.
2. The stream topic defaults to `#` (subscribed as `<gcid>/#`), discovering all vehicles
   from incoming messages. A narrower topic can optionally be set in integration options.
3. Stream host and port use BMW defaults automatically (`customer.streaming-cardata.bmwgroup.com:9000`).
4. The integration uses your BMW `gcid` as MQTT username and token as MQTT password.

The MQTT listener runs as an entry-owned background task: it does not hold up Home
Assistant startup and is cancelled when the integration unloads or Home Assistant
shuts down. MQTT dependencies are imported through Home Assistant's asynchronous
import helper, avoiding blocking imports on the event loop. With the default `#`
topic, vehicles are discovered from saved REST readings or the first incoming MQTT
message; MQTT-only readings still wait for new stream messages after a restart.

If streaming was not enabled during initial setup, remove and re-add the integration with
streaming enabled. BMW must issue a new token containing the
`cardata:streaming:read` scope; changing the option alone cannot add that scope.

Existing entries authorized without `cardata:streaming:read` must be removed and re-added.

## Optional REST battery and charging sensors

1. Subscribe your BMW CarData client to `cardata:api:read`.
2. Enable REST sensors in integration options. The integration chooses the newest
   active container containing all three required fields:
   `vehicle.drivetrain.electricEngine.charging.level`,
   `vehicle.drivetrain.electricEngine.charging.status`, and
   `vehicle.drivetrain.electricEngine.charging.method`.
   If no compatible container exists, it creates one containing only these fields.
   You do not need to find or enter a container ID.
3. Complete the reauthorization prompted by Home Assistant if your existing token
   lacks REST access. Existing entity IDs are preserved.

Battery Level selects the newest valid percentage from MQTT and available REST
readings, and exposes the selected `source` and BMW `timestamp` as attributes.
Timezone-aware timestamps take precedence over missing or invalid timestamps;
when timestamps are equal or both cannot be compared, REST is preferred. If REST
fails, a valid MQTT battery reading remains available. Charging Status uses REST
exclusively, and a Charging Method sensor is added. All other sensors, binary sensors
and trackers continue to use MQTT.
Disable REST sensors to return to MQTT-only operation. Existing beta installations
with a container ID automatically migrate to automatic selection, preserving their
REST on/off setting, MQTT topic, entity IDs and request count. MQTT-only installations
remain MQTT-only.

One telematics request supplies all three REST sensors. Requests are spaced at least
two hours apart per discovered VIN, including across restarts and option reloads:
normally **12 data requests/day for one vehicle**, versus BMW's shared **50/day** quota.
Container selection is cached across restarts and checked once per UTC day when a
vehicle needs a snapshot. If the newest active container is compatible, discovery
adds two calls (list and details), for normally **14 total REST calls/day** for one
vehicle. Finding an older compatible container adds a details call per candidate.
With no active containers, initial setup uses one list call and one creation call.
BMW allows at most 10 containers; creation errors are logged, and existing containers
are never deleted to make room. If all 10 active containers are incompatible, REST
container checks pause until the next UTC day rather than repeatedly spending quota.

Vehicle VINs are discovered from the stream topic or incoming MQTT data; no vehicle
listing request is needed. Additional vehicles consume additional data calls, but
share the same selected container. Discovery, creation and failed calls all count
toward the integration's persisted local daily limit, which stops at
50 requests, but cannot count requests made by other apps. HTTP 429 pauses REST until
the next UTC day; MQTT continues normally. Failed REST reads make the charging
REST sensors unavailable; Battery Level remains available if MQTT has a valid
reading. No immediate retries consume extra calls.

REST readings are BMW's latest stored values, not live vehicle commands. Each REST
sensor exposes the field's BMW timestamp. Successful readings and their availability
are saved across restarts, so the two-hour cooldown does not leave REST sensors
unavailable just because Home Assistant restarted. Failed REST readings are not used
until a successful refresh; old REST readings do not hide a connection or quota
failure. Existing installations without saved readings must wait for one successful
refresh before this restoration is available. Missing values remain unknown unless
Battery Level has a valid MQTT reading.

Each discovered vehicle has a **Refresh REST data** button when REST is enabled.
Press it to fetch all three REST readings immediately for that vehicle, bypassing
its two-hour cooldown. The button remains usable when REST sensors are unavailable
and reports request, authorization, or quota errors in Home Assistant.
Manual requests share the persisted 50-call daily budget with automatic polling
and cannot bypass BMW's quota block. Normally one press uses one snapshot call;
container discovery or creation can use additional calls. A manual attempt also
starts a new two-hour automatic cooldown for that vehicle, including after a failed
snapshot request. Other vehicles and MQTT are unaffected. BMW still returns its
latest stored values; this button does not wake the car or command a live measurement.

For unavailable REST sensors, enable debug logging through Home Assistant's
`logger` configuration:

```yaml
logger:
  logs:
    custom_components.bmw_cardata: debug
```

Logs use Home Assistant's logging handlers; no separate `bmw_cardata.log` is created.
The integration log reports whether polling is waiting for MQTT vehicle discovery,
reauthorization, the daily quota reset, or a per-vehicle cooldown. Cooldown entries
include the earliest eligible request time and whether saved readings exist; times
use UTC (`+00:00`). The periodic check runs every two hours from setup/reload, so
eligibility does not mean a request runs immediately. The log also reports the next
periodic check, local request counts and successful snapshots without logging tokens
or REST reading values. Do not reset the integration or its counter to force retries.

## Tests

With `aiohttp` and `voluptuous` available, run `python -m unittest discover -s tests -v`.
The focused tests mock Home Assistant interfaces; they do not start Home Assistant
or call BMW services.

## HACS default-list submission

This repository is currently installed as a custom repository. Inclusion in the
default list requires review by HACS; it is not automatic.

Before submitting, follow the [HACS inclusion requirements](https://hacs.xyz/docs/publish/include/):

1. Set a GitHub repository description and topics, and keep issues enabled.
2. Push the preparation changes and verify both jobs in the **Validate** workflow
   pass: HACS (without ignored checks) and Hassfest.
3. Publish a new stable GitHub release containing these changes **after** validation
   succeeds. Older releases do not contain the submission metadata.
4. Fork `hacs/default` and create a new branch from its `master` branch.
5. Add `"koenraadhaedens/BMW-Cardata"` alphabetically to its `integration` JSON list.
6. Open an editable pull request as the repository owner or a major contributor.
   Complete the upstream checklist honestly and link the new release and both
   successful validation runs. Do not request reviewers.

HACS review can take months. Users can continue installing the custom repository
while the submission is pending.

## License

The integration code is licensed under the [MIT License](LICENSE). BMW names and
brand assets remain subject to their respective owners' rights.
