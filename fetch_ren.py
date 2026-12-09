#!/usr/bin/env python3
"""fetch_ren.py - Portuguese generation mix for data/ren-generation.json.

The file keeps its name and shape, but the data does not come from REN: this
script makes no request to REN (or to anyone). REN's Data Hub, which it used
to ask first, never gave the feed usable data (no ren-generation.json in the
repository's history has REN's data), and the site no longer cites REN. It
copies the PT zone that fetch_entsoe.py wrote to data/generation-mix.json
earlier in the same run, as fetch_ree.py does for Spain:

    {updated, source, mix: {technology: MW}, total_mw, renewable_pct, data_time}

`updated` is the time the PT zone itself was obtained from ENTSO-E (its
fetched_at), not the time of the copy nor of the file it is copied from: when
ENTSO-E did not answer for Portugal and the zone was kept from an earlier run
(see carry_over.py), the copy carries that earlier time, so it never looks
fresher than its source. `data_time` is the zone's too: the time the mix
itself is for. The `fallback` flag is gone (nothing on the site reads it):
ENTSO-E is the only source. The site's JavaScript reads `mix`, `total_mw` and
`renewable_pct` only.

Standard library only. If generation-mix.json has no usable PT zone, the
previous ren-generation.json is kept.
"""

import sys

from carry_over import DATA_TIME, entry_time
from feed_common import load_json, write_json

OUT_PATH = 'data/ren-generation.json'
GEN_MIX_PATH = 'data/generation-mix.json'
SOURCE = 'ENTSO-E Transparency Platform'


def from_generation_mix(gen_mix):
    """The PT zone of generation-mix.json in the ren-generation.json shape, or
    None when it has no usable mix."""
    pt = ((gen_mix or {}).get('zones') or {}).get('PT')
    if not pt or not pt.get('mix'):
        return None
    mix = pt['mix']
    result = {
        'updated': entry_time(pt, gen_mix),           # when the zone was obtained
        'source': SOURCE,
        'mix': mix,
        'total_mw': pt.get('total_mw') if pt.get('total_mw') is not None else sum(mix.values()),
        'renewable_pct': pt.get('renewable_pct', 0),
    }
    if pt.get(DATA_TIME):
        result[DATA_TIME] = pt[DATA_TIME]             # the time the mix itself is for
    return result


def main():
    result = from_generation_mix(load_json(GEN_MIX_PATH))
    if not result:
        print(f'No PT zone in {GEN_MIX_PATH} - keeping the previous {OUT_PATH}')
        return 1

    if load_json(OUT_PATH) == result:
        print(f'{OUT_PATH} already has the PT data of {result["updated"]} - nothing to do')
        return 0

    write_json(OUT_PATH, result, indent=2)
    print('Wrote %s (PT from ENTSO-E, data of %s): %d MW, %.1f%% renewable'
          % (OUT_PATH, result['updated'], result['total_mw'], result['renewable_pct']))
    return 0


if __name__ == '__main__':
    sys.exit(main())
