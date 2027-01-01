# Bitcart: rent TRON energy instead of burning TRX

[Русский](https://github.com/Tronergy/bitcart-tron-energy/blob/main/README.ru.md)

A free plugin for the self-hosted payment processor [Bitcart](https://github.com/bitcart/bitcart). It makes USDT (TRC-20) payouts and refunds cheaper: Bitcart rents energy for one hour right before the transfer, and nothing has to be staked.

| One USDT transfer | Bitcart burns | With rented energy |
|---|---|---|
| Recipient holds USDT | 64,285 energy, 6.43 TRX | 1.06 to 2.13 TRX (hourly prices, 23 to 30 December 2026) |
| Recipient holds no USDT | 130,285 energy, 13.03 TRX | about twice that |

[Price right now](https://tronergy.io/price), or as JSON: `curl https://apiv2.tronergy.io/api/relayer_tron/public/rate`. Bandwidth costs the same either way.

Receiving USDT costs you nothing on TRON, so the plugin only helps if you send payouts or refunds from Bitcart. If you withdraw with another wallet, you don't need it.

This is an independent plugin by [Tronergy](https://tronergy.io), the service that rents out the energy. It isn't made or reviewed by the Bitcart team.

## Preview before installing

For a USDT payout or refund on TRON mainnet, your shop is the sender. [Run the offline example](https://docs.tronergy.io/docs/guides/usdt-fee-preview#replit) with Node.js 22 or later. In the extracted starter folder, run `node transfer-preview.mjs` with no arguments. Compare **1-hour energy rental** for recipients with and without USDT. Your shop still covers bandwidth.

The example uses fictional data. It needs no wallet or API key, runs separately from Bitcart and places no order.

## Install

Version 0.1.0 was tested with Bitcart **0.11.2.0**. The manifest allows `>=0.11.2.0,<0.12.0.0`. Other versions in that range are untested.

You need a TRX wallet that has the USDT contract, and an API key from [dash.tronergy.io](https://dash.tronergy.io) with some TRX on its balance. That balance pays for the orders and can't be withdrawn, so start with a small amount.

1. Download `tron-energy.bitcart` from [releases](https://github.com/Tronergy/bitcart-tron-energy/releases). To build it yourself: `zip -r tron-energy.bitcart manifest.json LICENSE README.md src`.
2. In the Bitcart admin panel, open **Plugins**, then **Installed Plugins**. Under **Upload plugin**, select the file and start installation. When prompted, choose **Reload Plugins**.
3. On the server policies page, under "Plugin: tron_energy", enter the API key and turn renting on.

The plugin does nothing until both are set. It doesn't change the database schema.

## If Tronergy is down

The payout goes out as before and burns TRX. **Keep the usual TRX on the wallet for this.** Without it a USDT transfer fails on the network, and Bitcart can still show the payout as complete ([issue 672](https://github.com/bitcart/bitcart/issues/672)).

- Renting happens before Bitcart builds the transfer. The plugin never sends or repeats a transfer itself. It signs a test copy, which it throws away, to see that the wallet has its private key.
- The energy counts only when your own node shows it. The plugin waits 30 seconds at most for one payout. After such a wait it burns TRX for 5 minutes before it tries to rent again.
- An unclear answer is repeated with the same order key, so the energy isn't bought twice.
- If burning is cheaper, the price can't be locked, or renting costs more than the maximum fee of the payout, it doesn't rent.
- Energy that arrives too late is paid for as well, on top of the burned TRX. It stays on the wallet for an hour.

Waiting for energy makes a payout slower, so the plugin also guards against a second click: while a payout is being sent, the same payout isn't started again. If you cancel, edit or delete it during the wait, it isn't sent. If the server crashes in the middle, sending that payout is possible again after about 3.5 minutes. Check the wallet on a block explorer first.

## Settings

| Setting | Default | |
|---|---|---|
| `enabled` | off | |
| `all_users` | off | Off: only payouts of server admins rent energy. On: every user of your Bitcart server spends your Tronergy balance |
| `api_key` | empty | Stored as plain text in Bitcart's database and its backups, visible to server admins. It stays there after you remove the plugin, so empty the field first |
| `api_url` | `https://apiv2.tronergy.io/api` | Rental API, https only |
| `timeout_seconds` | `30` | Longest wait for one payout, 10 to 60 |

A value that isn't allowed is not saved, and the panel doesn't say so. Reload the page to see what is stored.

Tronergy never sees your private keys or seed. It gets the wallet's address and the amount of energy.

## Limits

- Only USDT on TRON mainnet. Other coins and tokens are sent as before.
- Payouts in one list are sent one after another, and each waits for its own energy. With a long list the admin panel may stop waiting for the answer. Look at the payout statuses before you do anything else.
- Bitcart's "used fee" shows only the burned TRX. The price of the rent is in the log and in your Tronergy account.

## What is tested

The [tests](https://github.com/Tronergy/bitcart-tron-energy/blob/main/tests/test_tron_energy.py) run in the code of Bitcart 0.11.2.0 with a real database and Redis. A local rental service refuses, hangs, fails or cuts the answer off at each step, and every payout must still be sent exactly once. Energy and fees were compared with Bitcart's own TRX daemon on mainnet, read-only. The packaged plugin was installed through Bitcart's API on a test instance, and its settings were opened and saved in the admin panel.

No paid mainnet order has been made through this plugin yet. Try it with one small payout first and look for `tron_energy` in the log.

Run `tests/run.sh PATH_TO_BITCART` from the source repository.

Questions and errors: [issues](https://github.com/Tronergy/bitcart-tron-energy/issues). MIT licence.
