# IRIMO_TelBot
Iran Meteorological Organization Dataset (Telegram Bot)

Selecting a station displays a Persian summary with its first and last dates
(Gregorian), approximate duration, and coverage and missing percentages for each
meteorological variable. **Download** sends the station CSV and PDF guide;
**Back to stations** returns to the same province and station-list page.
Viewing summaries does not consume download quota. Limits are checked when the
user presses Download.

Summaries for every station are computed from `DATA_PATH` (default:
`Iran_Data.parquet`) once at startup and cached in memory. Restart the bot after
replacing the source data to refresh them.

Coverage is the number of distinct dates with a valid value divided by all
calendar days from the station's first through last date, inclusive. Days with no
record count as missing. For duplicate dates, any valid value covers that day for
the corresponding variable. Null, NaN, infinite values, and the source's `-9999`
missing-value marker do not count as coverage; zero and other negative values
remain valid. Identifiers, coordinates, and elevation are excluded from the
variable list. Variable names match the CSV column names.

Run the tests with `python -m unittest discover -s tests -v` in an environment
with the project dependencies installed.
