import asyncio
import krex.async_support as krex
import os
from dotenv import load_dotenv
load_dotenv()
BINGX_API_KEY = "53PK0sGmw0TDuOkapyxGaxMB7zz6taCcw4GmDwk7olahxQn8TBZ5kl8Je4Gkm3s54uTvycCWQXWCoPTInsAg"
BINGX_API_SECRET = "9rR1Ktb2GgVfSRZkFUo7ISaxcOIhJNdhI71pv7M2LMC9SPYYxHc9LvZeGoSdtnpc3VI4Fypck06LnLdCSSyw"
async def main():
    client = await krex.bingx(
        api_key=BINGX_API_KEY,
        api_secret=BINGX_API_SECRET,
    )
    try:
        balance = (await client.get_account_balance())['data']
        print(balance)

        balances = {}
        print(type(balance))
        print(balance)
        for asset in balance:
            print(asset)
            tmp = model_parser(
                AssetBalance(
                    total=float(asset["balance"]),
                    available=float(asset.get("available", asset.get("equity", 0))),
                    notional=float(asset.get("usdValue", asset["balance"])),
                    liability=float(asset.get("cumRealisedPnl", 0.0)),
                    interest=float(asset.get("accruedInterest", 0.0)) or 0.0,

                    total=float(asset.get("balance", 0)),
            available=float(asset.get("available", asset.get("equity", 0))),
            notional=float(asset.get("usdValue", 0)),
            liability=float(asset.get("cumRealisedPnl", 0)),
            interest=float(asset.get("accruedInterest") or 0),
                )
            )
            balances[asset["asset"]] = tmp

    finally:
        await client.close()
if __name__ == "__main__":
    asyncio.run(main())