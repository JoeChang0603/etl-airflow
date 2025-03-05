def filter_portfolio(portfolios: dict, exchange: str) -> list:
    target_portfolios = []
    for portfolio in portfolios:
        if portfolio["exchange"] == exchange:
            target_portfolios.append(portfolio)
    return target_portfolios
