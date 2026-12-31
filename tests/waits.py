# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""
How long the process tests wait for the helper. Every wait goes through `wait_s`.

The waits are short, so a helper that is stuck fails its test soon. On a very busy
machine the helper's real work can take longer: TABMAIL_TEST_WAIT_SCALE=10 makes
every wait ten times as long.
"""

import os

WAIT_SCALE = float(os.environ.get("TABMAIL_TEST_WAIT_SCALE", "1"))


def wait_s(seconds):
    return seconds * WAIT_SCALE
