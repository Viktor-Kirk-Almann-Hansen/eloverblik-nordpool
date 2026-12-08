# Eloverblik Nordpool Integration

Combines Eloverblik hourly consumption data with Nord Pool prices and ElprisAPI's historical, all-in price data to create:
- Long-term energy statistics (`eloverblik_nordpool:consumption_...` and `eloverblik_nordpool:total_cost_...`)
- Hourly sensors (today/tomorrow adjusted prices + grid tariffs)
- Energy Dashboard support for consumption and estimated cost

Historical costs are calculated locally as consumption × (ElprisAPI total price before VAT + markup) × configured VAT.
ElprisAPI provides the historical hourly spot price, electricity tax, system and transmission tariffs,
and grid-operator tariff. The integration requests price data with GET and never sends consumption
data to ElprisAPI. Cost statistics are rebuilt to cover available consumption history (up to three
years). They are estimates, not utility-bill amounts.

## Installation
1. HACS → Integrations → Add repository → `GKHerping/eloverblik-nordpool`
2. Restart Home Assistant
3. Configuration → Integrations → Add "Eloverblik Nordpool Integration"

## Configuration
All via config flow:
- Eloverblik refresh token
- Metering point ID
- Nord Pool config entry ID
- ElprisAPI key and grid operator slug (for example, `n1`)
- Optional: fortjeneste (DKK/kWh), VAT %

Get a free API key from [elprisapi.dk](https://elprisapi.dk). Existing installations can enter
the key and operator under the integration's **Configure** options; the cost statistic is then
rebuilt from the consumption history already stored in Home Assistant.

## Energy Dashboard
- Grid consumption → `eloverblik_nordpool:consumption_...`
- Cost tracking → `eloverblik_nordpool:total_cost_...`

## Support
- [Issues](https://github.com/YOUR_GITHUB_USERNAME/eloverblik-nordpool/issues)
- [Documentation](https://github.com/YOUR_GITHUB_USERNAME/eloverblik-nordpool/blob/main/README.md)
