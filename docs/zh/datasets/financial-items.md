# 财务报表科目

<!-- 由 scripts/dev/sync_docs.py 从 src/cnequity/domain/financial_items.py 生成，请勿手改。 -->

`financial_statement_items` 的每个 `(statement_type, item_code)` 都在这里。报表科目取自东方财富 F10 的一般企业（G）、银行（B）、保险（I）、证券（S）四类报表，表中各类一列给出东方财富的字段名，空着的类型不报这个科目。原有的 30 个科目口径不变，金融企业上对应的字段按湖里已有的值实测确定，例如银行的 `revenue` 是营业收入。`indicator` 是业绩报表 `RPT_LICO_FN_CPD` 的每股和比率指标。

带 \* 的是原有科目。其余科目由 F10 每日采集写入；`[financial_statement_items] statements = "dmsk"`（默认）时，原有科目仍由业绩报表和 DMSK 报表写入。

## 资产负债表（balance）

| item_code | 名称 | 单位 | G | B | I | S |
|---|---|---|---|---|---|---|
| `monetary_funds`\* | 货币资金 | 元 | `MONETARYFUNDS` | `CASH_DEPOSIT_PBC` | `MONETARYFUNDS` | `MONETARYFUNDS` |
| `accounts_receivable`\* | 应收账款 | 元 | `ACCOUNTS_RECE` | `ACCOUNTS_RECE` | `ACCOUNTS_RECE` | `RECEIVABLES` |
| `inventory`\* | 存货 | 元 | `INVENTORY` |  |  |  |
| `fixed_assets`\* | 固定资产 | 元 | `FIXED_ASSET` | `FIXED_ASSET` | `FIXED_ASSET` | `FIXED_ASSET` |
| `total_assets`\* | 资产总计 | 元 | `TOTAL_ASSETS` | `TOTAL_ASSETS` | `TOTAL_ASSETS` | `TOTAL_ASSETS` |
| `total_liabilities`\* | 负债合计 | 元 | `TOTAL_LIABILITIES` | `TOTAL_LIABILITIES` | `TOTAL_LIABILITIES` | `TOTAL_LIABILITIES` |
| `total_equity`\* | 股东权益合计 | 元 | `TOTAL_EQUITY` | `TOTAL_EQUITY` | `TOTAL_EQUITY` | `TOTAL_EQUITY` |
| `settle_excess_reserve` | 结算备付金 | 元 | `SETTLE_EXCESS_RESERVE` |  | `SETTLE_EXCESS_RESERVE` | `SETTLE_EXCESS_RESERVE` |
| `lend_fund` | 拆出资金 | 元 | `LEND_FUND` | `LEND_FUND` | `LEND_FUND` | `LEND_FUND` |
| `trade_finasset_notfvtpl` | 交易性金融资产 | 元 | `TRADE_FINASSET_NOTFVTPL` | `TRADE_FINASSET_NOTFVTPL` | `TRADE_FINASSET_NOTFVTPL` | `TRADE_FINASSET_NOTFVTPL` |
| `fin_fund` | 融出资金 | 元 | `FIN_FUND` |  |  | `FIN_FUND` |
| `fvtpl_finasset` | 以公允价值计量且其变动计入当期损益的金融资产 | 元 | `FVTPL_FINASSET` | `FVTPL_FINASSET` | `FVTPL_FINASSET` | `FVTPL_FINASSET` |
| `trade_finasset` | 交易性金融资产 | 元 | `TRADE_FINASSET` | `TRADE_FINASSET` | `TRADE_FINASSET` | `TRADE_FINASSET` |
| `appoint_fvtpl_finasset` | 指定以公允价值计量且其变动计入当期损益的金融资产 | 元 | `APPOINT_FVTPL_FINASSET` | `APPOINT_FVTPL_FINASSET` | `APPOINT_FVTPL_FINASSET` | `APPOINT_FVTPL_FINASSET` |
| `derive_finasset` | 衍生金融资产 | 元 | `DERIVE_FINASSET` | `DERIVE_FINASSET` | `DERIVE_FINASSET` | `DERIVE_FINASSET` |
| `note_accounts_rece` | 应收票据及应收账款 | 元 | `NOTE_ACCOUNTS_RECE` |  |  |  |
| `note_rece` | 应收票据 | 元 | `NOTE_RECE` | `NOTE_RECE` | `NOTE_RECE` | `NOTE_RECE` |
| `finance_rece` | 应收款项融资 | 元 | `FINANCE_RECE` | `FINANCE_RECE` | `FINANCE_RECE` | `FINANCE_RECE` |
| `prepayment` | 预付款项 | 元 | `PREPAYMENT` |  |  |  |
| `premium_rece` | 应收保费 | 元 | `PREMIUM_RECE` |  | `PREMIUM_RECE` |  |
| `reinsure_rece` | 应收分保账款 | 元 | `REINSURE_RECE` |  | `REINSURE_RECE` |  |
| `rc_reserve_rece` | 应收分保合同准备金 | 元 | `RC_RESERVE_RECE` |  | `RC_RESERVE_RECE` |  |
| `total_other_rece` | 其他应收款合计 | 元 | `TOTAL_OTHER_RECE` |  |  |  |
| `interest_rece` | 应收利息 | 元 | `INTEREST_RECE` | `INTEREST_RECE` | `INTEREST_RECE` | `INTEREST_RECE` |
| `dividend_rece` | 应收股利 | 元 | `DIVIDEND_RECE` |  |  | `DIVIDEND_RECE` |
| `other_rece` | 其他应收款 | 元 | `OTHER_RECE` |  | `OTHER_RECE` |  |
| `export_refund_rece` | 应收出口退税 | 元 | `EXPORT_REFUND_RECE` |  |  |  |
| `subsidy_rece` | 应收补贴款 | 元 | `SUBSIDY_RECE` |  |  |  |
| `internal_rece` | 内部应收款 | 元 | `INTERNAL_RECE` |  |  |  |
| `buy_resale_finasset` | 买入返售金融资产 | 元 | `BUY_RESALE_FINASSET` | `BUY_RESALE_FINASSET` | `BUY_RESALE_FINASSET` | `BUY_RESALE_FINASSET` |
| `amortize_cost_finasset` | 以摊余成本计量的金融资产 | 元 | `AMORTIZE_COST_FINASSET` | `AMORTIZE_COST_FINASSET` | `AMORTIZE_COST_FINASSET` | `AMORTIZE_COST_FINASSET` |
| `fvtoci_finasset` | 以公允价值计量且其变动计入其他综合收益的金融资产 | 元 | `FVTOCI_FINASSET` | `FVTOCI_FINASSET` | `FVTOCI_FINASSET` | `FVTOCI_FINASSET` |
| `contract_asset` | 合同资产 | 元 | `CONTRACT_ASSET` |  |  |  |
| `holdsale_asset` | 持有待售资产 | 元 | `HOLDSALE_ASSET` | `HOLDSALE_ASSET` | `HOLDSALE_ASSET` | `HOLDSALE_ASSET` |
| `noncurrent_asset_1year` | 一年内到期的非流动资产 | 元 | `NONCURRENT_ASSET_1YEAR` |  |  |  |
| `other_current_asset` | 其他流动资产 | 元 | `OTHER_CURRENT_ASSET` |  |  |  |
| `current_asset_other` | 流动资产其他项目 | 元 | `CURRENT_ASSET_OTHER` |  |  |  |
| `total_current_assets` | 流动资产合计 | 元 | `TOTAL_CURRENT_ASSETS` |  |  |  |
| `loan_advance` | 发放贷款及垫款 | 元 | `LOAN_ADVANCE` | `LOAN_ADVANCE` | `LOAN_ADVANCE` |  |
| `creditor_invest` | 债权投资 | 元 | `CREDITOR_INVEST` | `CREDITOR_INVEST` | `CREDITOR_INVEST` | `CREDITOR_INVEST` |
| `amortize_cost_ncfinasset` | 以摊余成本计量的金融资产（非流动） | 元 | `AMORTIZE_COST_NCFINASSET` |  |  |  |
| `other_creditor_invest` | 其他债权投资 | 元 | `OTHER_CREDITOR_INVEST` | `OTHER_CREDITOR_INVEST` | `OTHER_CREDITOR_INVEST` | `OTHER_CREDITOR_INVEST` |
| `fvtoci_ncfinasset` | 以公允价值计量且其变动计入其他综合收益的金融资产（非流动） | 元 | `FVTOCI_NCFINASSET` |  |  |  |
| `available_sale_finasset` | 可供出售金融资产 | 元 | `AVAILABLE_SALE_FINASSET` | `AVAILABLE_SALE_FINASSET` | `AVAILABLE_SALE_FINASSET` | `AVAILABLE_SALE_FINASSET` |
| `hold_maturity_invest` | 持有至到期投资 | 元 | `HOLD_MATURITY_INVEST` | `HOLD_MATURITY_INVEST` | `HOLD_MATURITY_INVEST` | `HOLD_MATURITY_INVEST` |
| `long_rece` | 长期应收款 | 元 | `LONG_RECE` |  |  |  |
| `long_equity_invest` | 长期股权投资 | 元 | `LONG_EQUITY_INVEST` | `LONG_EQUITY_INVEST` | `LONG_EQUITY_INVEST` | `LONG_EQUITY_INVEST` |
| `other_equity_invest` | 其他权益工具投资 | 元 | `OTHER_EQUITY_INVEST` | `OTHER_EQUITY_INVEST` | `OTHER_EQUITY_INVEST` | `OTHER_EQUITY_INVEST` |
| `other_noncurrent_finasset` | 其他非流动金融资产 | 元 | `OTHER_NONCURRENT_FINASSET` |  |  |  |
| `invest_realestate` | 投资性房地产 | 元 | `INVEST_REALESTATE` | `INVEST_REALESTATE` | `INVEST_REALESTATE` | `INVEST_REALESTATE` |
| `cip` | 在建工程 | 元 | `CIP` | `CIP` | `CIP` | `CIP` |
| `useright_asset` | 使用权资产 | 元 | `USERIGHT_ASSET` | `USERIGHT_ASSET` | `USERIGHT_ASSET` | `USERIGHT_ASSET` |
| `project_material` | 工程物资 | 元 | `PROJECT_MATERIAL` |  |  |  |
| `fixed_asset_disposal` | 固定资产清理 | 元 | `FIXED_ASSET_DISPOSAL` |  |  |  |
| `productive_biology_asset` | 生产性生物资产 | 元 | `PRODUCTIVE_BIOLOGY_ASSET` |  |  |  |
| `oil_gas_asset` | 油气资产 | 元 | `OIL_GAS_ASSET` |  |  |  |
| `intangible_asset` | 无形资产 | 元 | `INTANGIBLE_ASSET` | `INTANGIBLE_ASSET` | `INTANGIBLE_ASSET` | `INTANGIBLE_ASSET` |
| `develop_expense` | 开发支出 | 元 | `DEVELOP_EXPENSE` |  |  |  |
| `goodwill` | 商誉 | 元 | `GOODWILL` | `GOODWILL` | `GOODWILL` | `GOODWILL` |
| `long_prepaid_expense` | 长期待摊费用 | 元 | `LONG_PREPAID_EXPENSE` | `LONG_PREPAID_EXPENSE` | `LONG_PREPAID_EXPENSE` | `LONG_PREPAID_EXPENSE` |
| `defer_tax_asset` | 递延所得税资产 | 元 | `DEFER_TAX_ASSET` | `DEFER_TAX_ASSET` | `DEFER_TAX_ASSET` | `DEFER_TAX_ASSET` |
| `other_noncurrent_asset` | 其他非流动资产 | 元 | `OTHER_NONCURRENT_ASSET` |  |  |  |
| `noncurrent_asset_other` | 非流动资产其他项目 | 元 | `NONCURRENT_ASSET_OTHER` |  |  |  |
| `total_noncurrent_assets` | 非流动资产合计 | 元 | `TOTAL_NONCURRENT_ASSETS` |  |  |  |
| `asset_other` | 资产其他项目 | 元 | `ASSET_OTHER` | `ASSET_OTHER` | `ASSET_OTHER` | `ASSET_OTHER` |
| `short_loan` | 短期借款 | 元 | `SHORT_LOAN` |  | `SHORT_LOAN` | `SHORT_LOAN` |
| `loan_pbc` | 向中央银行借款 | 元 | `LOAN_PBC` | `LOAN_PBC` |  |  |
| `accept_deposit_interbank` | 吸收存款及同业存放 | 元 | `ACCEPT_DEPOSIT_INTERBANK` |  |  |  |
| `borrow_fund` | 拆入资金 | 元 | `BORROW_FUND` | `BORROW_FUND` | `BORROW_FUND` | `BORROW_FUND` |
| `trade_finliab_notfvtpl` | 交易性金融负债 | 元 | `TRADE_FINLIAB_NOTFVTPL` | `TRADE_FINLIAB_NOTFVTPL` | `TRADE_FINLIAB_NOTFVTPL` | `TRADE_FINLIAB_NOTFVTPL` |
| `fvtpl_finliab` | 以公允价值计量且其变动计入当期损益的金融负债 | 元 | `FVTPL_FINLIAB` | `FVTPL_FINLIAB` | `FVTPL_FINLIAB` | `FVTPL_FINLIAB` |
| `trade_finliab` | 交易性金融负债 | 元 | `TRADE_FINLIAB` | `TRADE_FINLIAB` | `TRADE_FINLIAB` | `TRADE_FINLIAB` |
| `appoint_fvtpl_finliab` | 指定以公允价值计量且其变动计入当期损益的金融负债 | 元 | `APPOINT_FVTPL_FINLIAB` | `APPOINT_FVTPL_FINLIAB` | `APPOINT_FVTPL_FINLIAB` | `APPOINT_FVTPL_FINLIAB` |
| `derive_finliab` | 衍生金融负债 | 元 | `DERIVE_FINLIAB` | `DERIVE_FINLIAB` | `DERIVE_FINLIAB` | `DERIVE_FINLIAB` |
| `note_accounts_payable` | 应付票据及应付账款 | 元 | `NOTE_ACCOUNTS_PAYABLE` |  |  |  |
| `note_payable` | 应付票据 | 元 | `NOTE_PAYABLE` | `NOTE_PAYABLE` | `NOTE_PAYABLE` | `NOTE_PAYABLE` |
| `accounts_payable` | 应付账款 | 元 | `ACCOUNTS_PAYABLE` | `ACCOUNTS_PAYABLE` | `ACCOUNTS_PAYABLE` | `ACCOUNTS_PAYABLE` |
| `advance_receivables` | 预收款项 | 元 | `ADVANCE_RECEIVABLES` |  |  |  |
| `contract_liab` | 合同负债 | 元 | `CONTRACT_LIAB` |  |  |  |
| `sell_repo_finasset` | 卖出回购金融资产款 | 元 | `SELL_REPO_FINASSET` | `SELL_REPO_FINASSET` | `SELL_REPO_FINASSET` | `SELL_REPO_FINASSET` |
| `fee_commission_payable` | 应付手续费及佣金 | 元 | `FEE_COMMISSION_PAYABLE` |  | `FEE_COMMISSION_PAYABLE` |  |
| `staff_salary_payable` | 应付职工薪酬 | 元 | `STAFF_SALARY_PAYABLE` | `STAFF_SALARY_PAYABLE` | `STAFF_SALARY_PAYABLE` | `STAFF_SALARY_PAYABLE` |
| `tax_payable` | 应交税费 | 元 | `TAX_PAYABLE` | `TAX_PAYABLE` | `TAX_PAYABLE` | `TAX_PAYABLE` |
| `total_other_payable` | 其他应付款合计 | 元 | `TOTAL_OTHER_PAYABLE` |  |  |  |
| `interest_payable` | 应付利息 | 元 | `INTEREST_PAYABLE` | `INTEREST_PAYABLE` | `INTEREST_PAYABLE` | `INTEREST_PAYABLE` |
| `dividend_payable` | 应付股利 | 元 | `DIVIDEND_PAYABLE` | `DIVIDEND_PAYABLE` | `DIVIDEND_PAYABLE` | `DIVIDEND_PAYABLE` |
| `other_payable` | 其他应付款 | 元 | `OTHER_PAYABLE` |  | `OTHER_PAYABLE` |  |
| `reinsure_payable` | 应付分保账款 | 元 | `REINSURE_PAYABLE` |  | `REINSURE_PAYABLE` |  |
| `internal_payable` | 内部应付款 | 元 | `INTERNAL_PAYABLE` |  |  |  |
| `predict_current_liab` | 预计流动负债 | 元 | `PREDICT_CURRENT_LIAB` |  |  |  |
| `insurance_contract_reserve` | 保险合同准备金 | 元 | `INSURANCE_CONTRACT_RESERVE` |  | `INSURANCE_CONTRACT_RESERVE` |  |
| `agent_trade_security` | 代理买卖证券款 | 元 | `AGENT_TRADE_SECURITY` |  | `AGENT_TRADE_SECURITY` | `AGENT_TRADE_SECURITY` |
| `agent_underwrite_security` | 代理承销证券款 | 元 | `AGENT_UNDERWRITE_SECURITY` |  |  | `AGENT_UNDERWRITE_SECURITY` |
| `amortize_cost_finliab` | 以摊余成本计量的金融负债 | 元 | `AMORTIZE_COST_FINLIAB` | `AMORTIZE_COST_FINLIAB` | `AMORTIZE_COST_FINLIAB` | `AMORTIZE_COST_FINLIAB` |
| `short_bond_payable` | 应付短期债券 | 元 | `SHORT_BOND_PAYABLE` |  |  |  |
| `holdsale_liab` | 持有待售负债 | 元 | `HOLDSALE_LIAB` | `HOLDSALE_LIAB` | `HOLDSALE_LIAB` | `HOLDSALE_LIAB` |
| `noncurrent_liab_1year` | 一年内到期的非流动负债 | 元 | `NONCURRENT_LIAB_1YEAR` |  |  |  |
| `other_current_liab` | 其他流动负债 | 元 | `OTHER_CURRENT_LIAB` |  |  |  |
| `current_liab_other` | 流动负债其他项目 | 元 | `CURRENT_LIAB_OTHER` |  |  |  |
| `total_current_liab` | 流动负债合计 | 元 | `TOTAL_CURRENT_LIAB` |  |  |  |
| `long_loan` | 长期借款 | 元 | `LONG_LOAN` |  | `LONG_LOAN` | `LONG_LOAN` |
| `amortize_cost_ncfinliab` | 以摊余成本计量的金融负债（非流动） | 元 | `AMORTIZE_COST_NCFINLIAB` |  |  |  |
| `bond_payable` | 应付债券 | 元 | `BOND_PAYABLE` | `BOND_PAYABLE` | `BOND_PAYABLE` | `BOND_PAYABLE` |
| `preferred_shares_payable` | 优先股(应付债券) | 元 | `PREFERRED_SHARES_PAYBALE` | `PREFERRED_SHARES_PAYBALE` | `PREFERRED_SHARES_PAYBALE` | `PREFERRED_SHARES_PAYBALE` |
| `perpetual_bond_payable` | 永续债 | 元 | `PERPETUAL_BOND_PAYBALE` | `PERPETUAL_BOND_PAYBALE` | `PERPETUAL_BOND_PAYBALE` | `PERPETUAL_BOND_PAYBALE` |
| `lease_liab` | 租赁负债 | 元 | `LEASE_LIAB` | `LEASE_LIAB` | `LEASE_LIAB` | `LEASE_LIAB` |
| `long_payable` | 长期应付款 | 元 | `LONG_PAYABLE` |  |  |  |
| `long_staffsalary_payable` | 长期应付职工薪酬 | 元 | `LONG_STAFFSALARY_PAYABLE` |  |  |  |
| `special_payable` | 专项应付款 | 元 | `SPECIAL_PAYABLE` |  |  |  |
| `predict_liab` | 预计负债 | 元 | `PREDICT_LIAB` | `PREDICT_LIAB` | `PREDICT_LIAB` | `PREDICT_LIAB` |
| `defer_income` | 递延收益 | 元 | `DEFER_INCOME` |  |  |  |
| `defer_tax_liab` | 递延所得税负债 | 元 | `DEFER_TAX_LIAB` | `DEFER_TAX_LIAB` | `DEFER_TAX_LIAB` | `DEFER_TAX_LIAB` |
| `other_noncurrent_liab` | 其他非流动负债 | 元 | `OTHER_NONCURRENT_LIAB` |  |  |  |
| `noncurrent_liab_other` | 非流动负债其他项目 | 元 | `NONCURRENT_LIAB_OTHER` |  |  |  |
| `total_noncurrent_liab` | 非流动负债合计 | 元 | `TOTAL_NONCURRENT_LIAB` |  |  |  |
| `liab_other` | 负债其他项目 | 元 | `LIAB_OTHER` | `LIAB_OTHER` | `LIAB_OTHER` | `LIAB_OTHER` |
| `share_capital` | 实收资本（或股本） | 元 | `SHARE_CAPITAL` | `SHARE_CAPITAL` | `SHARE_CAPITAL` | `SHARE_CAPITAL` |
| `other_equity_tool` | 其他权益工具 | 元 | `OTHER_EQUITY_TOOL` | `OTHER_EQUITY_TOOL` | `OTHER_EQUITY_TOOL` | `OTHER_EQUITY_TOOL` |
| `preferred_shares` | 优先股 | 元 | `PREFERRED_SHARES` | `PREFERRED_SHARES` | `PREFERRED_SHARES` | `PREFERRED_SHARES` |
| `perpetual_bond` | 永续债 | 元 | `PERPETUAL_BOND` | `PERPETUAL_BOND` | `PERPETUAL_BOND` | `PERPETUAL_BOND` |
| `other_equity_other` | 其他权益工具 | 元 | `OTHER_EQUITY_OTHER` | `OTHER_EQUITY_OTHER` | `OTHER_EQUITY_OTHER` | `OTHER_EQUITY_OTHER` |
| `capital_reserve` | 资本公积 | 元 | `CAPITAL_RESERVE` | `CAPITAL_RESERVE` | `CAPITAL_RESERVE` | `CAPITAL_RESERVE` |
| `treasury_shares` | 库存股 | 元 | `TREASURY_SHARES` | `TREASURY_SHARES` |  | `TREASURY_SHARES` |
| `other_compre_income` | 其他综合收益 | 元 | `OTHER_COMPRE_INCOME` | `OTHER_COMPRE_INCOME` | `OTHER_COMPRE_INCOME` | `OTHER_COMPRE_INCOME` |
| `special_reserve` | 专项储备 | 元 | `SPECIAL_RESERVE` |  |  |  |
| `surplus_reserve` | 盈余公积 | 元 | `SURPLUS_RESERVE` | `SURPLUS_RESERVE` | `SURPLUS_RESERVE` | `SURPLUS_RESERVE` |
| `general_risk_reserve` | 一般风险准备 | 元 | `GENERAL_RISK_RESERVE` | `GENERAL_RISK_RESERVE` | `GENERAL_RISK_RESERVE` | `GENERAL_RISK_RESERVE` |
| `unconfirm_invest_loss` | 未确定的投资损失 | 元 | `UNCONFIRM_INVEST_LOSS` |  |  |  |
| `unassign_profit` | 未分配利润 | 元 | `UNASSIGN_RPOFIT` | `UNASSIGN_RPOFIT` | `UNASSIGN_RPOFIT` | `UNASSIGN_RPOFIT` |
| `assign_cash_dividend` | 拟分配现金股利 | 元 | `ASSIGN_CASH_DIVIDEND` |  |  |  |
| `convert_diff` | 外币报表折算差额 | 元 | `CONVERT_DIFF` | `CONVERT_DIFF` | `CONVERT_DIFF` | `CONVERT_DIFF` |
| `parent_equity_other` | 归属于母公司股东权益其他项目 | 元 | `PARENT_EQUITY_OTHER` | `PARENT_EQUITY_OTHER` | `PARENT_EQUITY_OTHER` | `PARENT_EQUITY_OTHER` |
| `total_parent_equity` | 归属于母公司股东权益总计 | 元 | `TOTAL_PARENT_EQUITY` | `TOTAL_PARENT_EQUITY` | `TOTAL_PARENT_EQUITY` | `TOTAL_PARENT_EQUITY` |
| `minority_equity` | 少数股东权益 | 元 | `MINORITY_EQUITY` | `MINORITY_EQUITY` | `MINORITY_EQUITY` | `MINORITY_EQUITY` |
| `equity_other` | 股东权益其他项目 | 元 | `EQUITY_OTHER` | `EQUITY_OTHER` | `EQUITY_OTHER` | `EQUITY_OTHER` |
| `liab_equity_other` | 负债和股东权益其他项目 | 元 | `LIAB_EQUITY_OTHER` | `LIAB_EQUITY_OTHER` | `LIAB_EQUITY_OTHER` | `LIAB_EQUITY_OTHER` |
| `total_liab_equity` | 负债和股东权益总计 | 元 | `TOTAL_LIAB_EQUITY` | `TOTAL_LIAB_EQUITY` | `TOTAL_LIAB_EQUITY` | `TOTAL_LIAB_EQUITY` |
| `deposit_interbank` | 存放同业款项 | 元 |  | `DEPOSIT_INTERBANK` |  |  |
| `precious_metal` | 贵金属 | 元 |  | `PRECIOUS_METAL` |  |  |
| `invest_rece` | 应收款项类投资 | 元 |  | `INVEST_RECE` | `INVEST_RECE` |  |
| `invest_subsidiary` | 对子公司的投资 | 元 |  | `INVEST_SUBSIDIARY` |  |  |
| `invest_joint` | 对联营和合营企业的投资 | 元 |  | `INVEST_JOINT` |  |  |
| `pend_mortgage_asset` | 待处理抵债资产 | 元 |  | `PEND_MORTGAGE_ASSET` |  |  |
| `mortgage_asset_impairment` | 抵债资产减值准备 | 元 |  | `MORTGAGE_ASSET_IMPAIRMENT` |  |  |
| `net_pendmortgage_asset` | 待处理抵债资产净额 | 元 |  | `NET_PENDMORTGAGE_ASSET` |  |  |
| `other_asset` | 其他资产 | 元 |  | `OTHER_ASSET` | `OTHER_ASSET` | `OTHER_ASSET` |
| `iofi_deposit` | 同业及其他金融机构存放款项 | 元 |  | `IOFI_DEPOSIT` | `IOFI_DEPOSIT` |  |
| `accept_deposit` | 吸收存款 | 元 |  | `ACCEPT_DEPOSIT` | `ACCEPT_DEPOSIT` |  |
| `outward_remit` | 汇出汇款 | 元 |  | `OUTWARD_REMIT` |  |  |
| `cd_note_payable` | 存款证及应付票据 | 元 |  | `CD_NOTE_PAYABLE` |  |  |
| `deposit_certificate` | 存款证 | 元 |  | `DEPOSIT_CERTIFICATE` |  |  |
| `subbond_payable` | 应付次级债券 | 元 |  | `SUBBOND_PAYABLE` | `SUBBOND_PAYABLE` |  |
| `other_liab` | 其他负债 | 元 |  | `OTHER_LIAB` | `OTHER_LIAB` | `OTHER_LIAB` |
| `invest_revalue_reserve` | 投资重估储备 | 元 |  | `INVEST_REVALUE_RESERVE` |  |  |
| `hedge_reserve` | 套期储备 | 元 |  | `HEDGE_RESERVE` |  |  |
| `advice_assign_dividend` | 建议分派股利 | 元 |  | `ADVICE_ASSIGN_DIVIDEND` |  |  |
| `rud_reserve_rece` | 应收分保未到期责任准备金 | 元 |  |  | `RUD_RESERVE_RECE` |  |
| `ruc_reserve_rece` | 应收分保未决赔偿准备金 | 元 |  |  | `RUC_RESERVE_RECE` |  |
| `rld_reserve_rece` | 应收分保寿险责任准备金 | 元 |  |  | `RLD_RESERVE_RECE` |  |
| `rhd_reserve_rece` | 应收分保长期健康险责任准备金 | 元 |  |  | `RHD_RESERVE_RECE` |  |
| `insured_pledge_loan` | 保户质押贷款 | 元 |  |  | `INSURED_PLEDGE_LOAN` |  |
| `refund_deposit_pay` | 存出保证金 | 元 |  |  | `REFUND_DEPOSIT_PAY` | `REFUND_DEPOSIT_PAY` |
| `creditor_plan_invest` | 债权计划投资 | 元 |  |  | `CREDITOR_PLAN_INVEST` |  |
| `time_deposit` | 定期存款 | 元 |  |  | `TIME_DEPOSIT` |  |
| `refund_capital_deposit` | 存出资本保证金 | 元 |  |  | `REFUND_CAPITAL_DEPOSIT` |  |
| `ind_acc_asset` | 独立账户资产 | 元 |  |  | `IND_ACC_ASSET` |  |
| `refund_deposit_rece` | 存入保证金 | 元 |  |  | `REFUND_DEPOSIT_RECE` |  |
| `advance_rece` | 预收账款 | 元 |  |  | `ADVANCE_RECE` |  |
| `advance_premium` | 预收保费 | 元 |  |  | `ADVANCE_PREMIUM` |  |
| `compensate_payable` | 应付赔付款 | 元 |  |  | `COMPENSATE_PAYABLE` |  |
| `policy_bonus_payable` | 应付保单红利 | 元 |  |  | `POLICY_BONUS_PAYABLE` |  |
| `insured_deposit_invest` | 保户储金及投资款 | 元 |  |  | `INSURED_DEPOSIT_INVEST` |  |
| `ud_reserve` | 未到期责任准备金 | 元 |  |  | `UD_RESERVE` |  |
| `uc_reserve` | 未决赔款准备金 | 元 |  |  | `UC_RESERVE` |  |
| `ld_reserve` | 寿险责任准备金 | 元 |  |  | `LD_RESERVE` |  |
| `hd_reserve` | 长期健康险责任准备金 | 元 |  |  | `HD_RESERVE` |  |
| `ind_acc_liab` | 独立账户负债 | 元 |  |  | `IND_ACC_LIAB` |  |
| `customer_deposit` | 客户资金存款 | 元 |  |  |  | `CUSTOMER_DEPOSIT` |
| `customer_credit_deposit` | 客户信用资金存款 | 元 |  |  |  | `CUSTOMER_CREDIT_DEPOSIT` |
| `customer_excess_reserve` | 客户备付金 | 元 |  |  |  | `CUSTOMER_EXCESS_RESERVE` |
| `credit_excess_reserve` | 信用备付金 | 元 |  |  |  | `CREDIT_EXCESS_RESERVE` |
| `fin_security` | 融出证券 | 元 |  |  |  | `FIN_SECURITY` |
| `trade_seat_fee` | 交易席位费 | 元 |  |  |  | `TRADE_SEAT_FEE` |
| `pledge_loan` | 质押借款 | 元 |  |  |  | `PLEDGE_LOAN` |
| `short_fin_payable` | 应付短期融资款 | 元 | `SHORT_FIN_PAYABLE` | `SHORT_FIN_PAYABLE` | `SHORT_FIN_PAYABLE` | `SHORT_FIN_PAYABLE` |
| `credit_agent_security` | 信用交易代理买卖证券款 | 元 |  |  |  | `CREDIT_AGENT_SECURITY` |
| `trade_risk_reserve` | 交易风险准备 | 元 |  |  |  | `TRADE_RISK_RESERVE` |

## 利润表（income）

| item_code | 名称 | 单位 | G | B | I | S |
|---|---|---|---|---|---|---|
| `revenue`\* | 营业总收入 | 元 | `TOTAL_OPERATE_INCOME` | `OPERATE_INCOME` | `OPERATE_INCOME` | `OPERATE_INCOME` |
| `operating_cost`\* | 营业成本 | 元 | `OPERATE_COST` |  |  |  |
| `sale_expense`\* | 销售费用 | 元 | `SALE_EXPENSE` |  |  |  |
| `manage_expense`\* | 管理费用 | 元 | `MANAGE_EXPENSE` | `BUSINESS_MANAGE_EXPENSE` | `BUSINESS_MANAGE_EXPENSE` | `BUSINESS_MANAGE_EXPENSE` |
| `finance_expense`\* | 财务费用 | 元 | `FINANCE_EXPENSE` |  | `FINANCE_EXPENSE` |  |
| `operating_profit`\* | 营业利润 | 元 | `OPERATE_PROFIT` | `OPERATE_PROFIT` | `OPERATE_PROFIT` | `OPERATE_PROFIT` |
| `total_profit`\* | 利润总额 | 元 | `TOTAL_PROFIT` | `TOTAL_PROFIT` | `TOTAL_PROFIT` | `TOTAL_PROFIT` |
| `income_tax`\* | 所得税 | 元 | `INCOME_TAX` | `INCOME_TAX` | `INCOME_TAX` | `INCOME_TAX` |
| `net_profit`\* | 归属于母公司股东的净利润 | 元 | `PARENT_NETPROFIT` | `PARENT_NETPROFIT` | `PARENT_NETPROFIT` | `PARENT_NETPROFIT` |
| `net_profit_deducted`\* | 扣除非经常性损益后的归属于母公司股东的净利润 | 元 | `DEDUCT_PARENT_NETPROFIT` | `DEDUCT_PARENT_NETPROFIT` | `DEDUCT_PARENT_NETPROFIT` | `DEDUCT_PARENT_NETPROFIT` |
| `operate_income` | 营业收入 | 元 | `OPERATE_INCOME` |  |  |  |
| `interest_income` | 利息收入 | 元 | `INTEREST_INCOME` | `INTEREST_INCOME` |  |  |
| `earned_premium` | 已赚保费 | 元 | `EARNED_PREMIUM` |  | `EARNED_PREMIUM` |  |
| `fee_commission_income` | 手续费及佣金收入 | 元 | `FEE_COMMISSION_INCOME` | `FEE_COMMISSION_INCOME` |  |  |
| `other_business_income` | 其他业务收入 | 元 | `OTHER_BUSINESS_INCOME` | `OTHER_BUSINESS_INCOME` | `OTHER_BUSINESS_INCOME` | `OTHER_BUSINESS_INCOME` |
| `toi_other` | 营业总收入其他项目 | 元 | `TOI_OTHER` |  |  |  |
| `total_operate_cost` | 营业总成本 | 元 | `TOTAL_OPERATE_COST` |  |  |  |
| `interest_expense` | 利息支出 | 元 | `INTEREST_EXPENSE` | `INTEREST_EXPENSE` | `INTEREST_EXPENSE` |  |
| `fee_commission_expense` | 手续费及佣金支出 | 元 | `FEE_COMMISSION_EXPENSE` | `FEE_COMMISSION_EXPENSE` | `FEE_COMMISSION_EXPENSE` |  |
| `surrender_value` | 退保金 | 元 | `SURRENDER_VALUE` |  | `SURRENDER_VALUE` |  |
| `net_compensate_expense` | 赔付支出净额 | 元 | `NET_COMPENSATE_EXPENSE` |  |  |  |
| `net_contract_reserve` | 提取保险合同准备金净额 | 元 | `NET_CONTRACT_RESERVE` |  |  |  |
| `policy_bonus_expense` | 保单红利支出 | 元 | `POLICY_BONUS_EXPENSE` |  | `POLICY_BONUS_EXPENSE` |  |
| `reinsure_expense` | 分保费用 | 元 | `REINSURE_EXPENSE` |  | `REINSURE_EXPENSE` |  |
| `other_business_cost` | 其他业务成本 | 元 | `OTHER_BUSINESS_COST` | `OTHER_BUSINESS_COST` | `OTHER_BUSINESS_COST` | `OTHER_BUSINESS_COST` |
| `operate_tax_add` | 税金及附加 | 元 | `OPERATE_TAX_ADD` | `OPERATE_TAX_ADD` | `OPERATE_TAX_ADD` | `OPERATE_TAX_ADD` |
| `research_expense` | 研发费用 | 元 | `RESEARCH_EXPENSE` |  |  |  |
| `fe_interest_expense` | 利息费用 | 元 | `FE_INTEREST_EXPENSE` |  |  |  |
| `fe_interest_income` | 利息收入 | 元 | `FE_INTEREST_INCOME` |  |  |  |
| `asset_impairment_loss` | 资产减值损失 | 元 | `ASSET_IMPAIRMENT_LOSS` | `ASSET_IMPAIRMENT_LOSS` | `ASSET_IMPAIRMENT_LOSS` | `ASSET_IMPAIRMENT_LOSS` |
| `credit_impairment_loss` | 信用减值损失 | 元 | `CREDIT_IMPAIRMENT_LOSS` | `CREDIT_IMPAIRMENT_LOSS` | `CREDIT_IMPAIRMENT_LOSS` | `CREDIT_IMPAIRMENT_LOSS` |
| `toc_other` | 营业总成本其他项目 | 元 | `TOC_OTHER` |  |  |  |
| `fairvalue_change_income` | 公允价值变动收益 | 元 | `FAIRVALUE_CHANGE_INCOME` | `FAIRVALUE_CHANGE_INCOME` |  | `FAIRVALUE_CHANGE_INCOME` |
| `invest_income` | 投资收益 | 元 | `INVEST_INCOME` | `INVEST_INCOME` | `INVEST_INCOME` | `INVEST_INCOME` |
| `invest_joint_income` | 对联营企业和合营企业的投资收益 | 元 | `INVEST_JOINT_INCOME` | `INVEST_JOINT_INCOME` | `INVEST_JOINT_INCOME` | `INVEST_JOINT_INCOME` |
| `net_exposure_income` | 净敞口套期收益 | 元 | `NET_EXPOSURE_INCOME` |  |  |  |
| `exchange_income` | 汇兑收益 | 元 | `EXCHANGE_INCOME` | `EXCHANGE_INCOME` | `EXCHANGE_INCOME` | `EXCHANGE_INCOME` |
| `asset_disposal_income` | 资产处置收益 | 元 | `ASSET_DISPOSAL_INCOME` | `ASSET_DISPOSAL_INCOME` | `ASSET_DISPOSAL_INCOME` | `ASSET_DISPOSAL_INCOME` |
| `asset_impairment_income` | 资产减值损失(新) | 元 | `ASSET_IMPAIRMENT_INCOME` |  |  |  |
| `credit_impairment_income` | 信用减值损失(新) | 元 | `CREDIT_IMPAIRMENT_INCOME` |  |  |  |
| `other_income` | 其他收益 | 元 | `OTHER_INCOME` | `OTHER_INCOME` | `OTHER_INCOME` | `OTHER_INCOME` |
| `operate_profit_other` | 营业利润其他项目 | 元 | `OPERATE_PROFIT_OTHER` | `OPERATE_PROFIT_OTHER` | `OPERATE_PROFIT_OTHER` | `OPERATE_PROFIT_OTHER` |
| `nonbusiness_income` | 营业外收入 | 元 | `NONBUSINESS_INCOME` | `NONBUSINESS_INCOME` | `NONBUSINESS_INCOME` | `NONBUSINESS_INCOME` |
| `noncurrent_disposal_income` | 非流动资产处置利得 | 元 | `NONCURRENT_DISPOSAL_INCOME` | `NONCURRENT_DISPOSAL_INCOME` | `NONCURRENT_DISPOSAL_INCOME` | `NONCURRENT_DISPOSAL_INCOME` |
| `nonbusiness_expense` | 营业外支出 | 元 | `NONBUSINESS_EXPENSE` | `NONBUSINESS_EXPENSE` | `NONBUSINESS_EXPENSE` | `NONBUSINESS_EXPENSE` |
| `noncurrent_disposal_loss` | 非流动资产处置净损失 | 元 | `NONCURRENT_DISPOSAL_LOSS` | `NONCURRENT_DISPOSAL_LOSS` | `NONCURRENT_DISPOSAL_LOSS` | `NONCURRENT_DISPOSAL_LOSS` |
| `effect_tp_other` | 影响利润总额的其他项目 | 元 | `EFFECT_TP_OTHER` | `EFFECT_TP_OTHER` | `EFFECT_TP_OTHER` | `EFFECT_TP_OTHER` |
| `effect_netprofit_other` | 影响净利润的其他项目 | 元 | `EFFECT_NETPROFIT_OTHER` | `EFFECT_NETPROFIT_OTHER` | `EFFECT_NETPROFIT_OTHER` | `EFFECT_NETPROFIT_OTHER` |
| `unconfirm_invest_loss` | 未确认投资损失 | 元 | `UNCONFIRM_INVEST_LOSS` |  |  |  |
| `netprofit` | 净利润 | 元 | `NETPROFIT` | `NETPROFIT` | `NETPROFIT` | `NETPROFIT` |
| `precombine_profit` | 被合并方在合并前实现利润 | 元 | `PRECOMBINE_PROFIT` |  |  |  |
| `continued_netprofit` | 持续经营净利润 | 元 | `CONTINUED_NETPROFIT` | `CONTINUED_NETPROFIT` | `CONTINUED_NETPROFIT` | `CONTINUED_NETPROFIT` |
| `discontinued_netprofit` | 终止经营净利润 | 元 | `DISCONTINUED_NETPROFIT` | `DISCONTINUED_NETPROFIT` | `DISCONTINUED_NETPROFIT` | `DISCONTINUED_NETPROFIT` |
| `minority_interest` | 少数股东损益 | 元 | `MINORITY_INTEREST` | `MINORITY_INTEREST` | `MINORITY_INTEREST` | `MINORITY_INTEREST` |
| `netprofit_other` | 净利润其他项目 | 元 | `NETPROFIT_OTHER` | `NETPROFIT_OTHER` | `NETPROFIT_OTHER` | `NETPROFIT_OTHER` |
| `basic_eps` | 基本每股收益 | 元/股 | `BASIC_EPS` | `BASIC_EPS` | `BASIC_EPS` | `BASIC_EPS` |
| `diluted_eps` | 稀释每股收益 | 元/股 | `DILUTED_EPS` | `DILUTED_EPS` | `DILUTED_EPS` | `DILUTED_EPS` |
| `other_compre_income` | 其他综合收益 | 元 | `OTHER_COMPRE_INCOME` | `OTHER_COMPRE_INCOME` | `OTHER_COMPRE_INCOME` | `OTHER_COMPRE_INCOME` |
| `parent_oci` | 归属于母公司股东的其他综合收益 | 元 | `PARENT_OCI` | `PARENT_OCI` | `PARENT_OCI` | `PARENT_OCI` |
| `minority_oci` | 归属于少数股东的其他综合收益 | 元 | `MINORITY_OCI` | `MINORITY_OCI` | `MINORITY_OCI` | `MINORITY_OCI` |
| `total_compre_income` | 综合收益总额 | 元 | `TOTAL_COMPRE_INCOME` | `TOTAL_COMPRE_INCOME` | `TOTAL_COMPRE_INCOME` | `TOTAL_COMPRE_INCOME` |
| `parent_tci` | 归属于母公司股东的综合收益总额 | 元 | `PARENT_TCI` | `PARENT_TCI` | `PARENT_TCI` | `PARENT_TCI` |
| `minority_tci` | 归属于少数股东的综合收益总额 | 元 | `MINORITY_TCI` | `MINORITY_TCI` | `MINORITY_TCI` | `MINORITY_TCI` |
| `interest_ni` | 利息净收入 | 元 |  | `INTEREST_NI` |  | `INTEREST_NI` |
| `fee_commission_ni` | 手续费及佣金净收入 | 元 |  | `FEE_COMMISSION_NI` |  | `FEE_COMMISSION_NI` |
| `operate_income_other` | 营业收入其他项目 | 元 |  | `OPERATE_INCOME_OTHER` | `OPERATE_INCOME_OTHER` | `OPERATE_INCOME_OTHER` |
| `operate_expense` | 营业支出 | 元 |  | `OPERATE_EXPENSE` | `OPERATE_EXPENSE` | `OPERATE_EXPENSE` |
| `operate_expense_other` | 营业支出其他项目 | 元 |  | `OPERATE_EXPENSE_OTHER` | `OPERATE_EXPENSE_OTHER` | `OPERATE_EXPENSE_OTHER` |
| `insurance_income` | 保险业务收入 | 元 |  |  | `INSURANCE_INCOME` |  |
| `reinsure_income` | 保险业务收入-分保费收入 | 元 |  |  | `REINSURE_INCOME` |  |
| `reinsure_premium` | 分出保费 | 元 |  |  | `REINSURE_PREMIUM` |  |
| `extract_unexpire_reserve` | 提取未到期责任准备金 | 元 |  |  | `EXTRACT_UNEXPIRE_RESERVE` |  |
| `bank_interest_ni` | 银行业务利息净收入 | 元 |  |  | `BANK_INTEREST_NI` |  |
| `bank_interest_income` | 银行业务利息收入 | 元 |  |  | `BANK_INTEREST_INCOME` |  |
| `bank_interest_expense` | 银行业务利息支出 | 元 |  |  | `BANK_INTEREST_EXPENSE` |  |
| `uninsurance_cni` | 非保险业务手续费及佣金净收入 | 元 |  |  | `UNINSURANCE_CNI` |  |
| `uninsurance_ci` | 非保险业务手续费及佣金收入 | 元 |  |  | `UNINSURANCE_CI` |  |
| `uninsurance_ce` | 非保险业务手续费及佣金支出 | 元 |  |  | `UNINSURANCE_CE` |  |
| `fairvalue_change` | 公允价值变动损益 | 元 |  |  | `FAIRVALUE_CHANGE` |  |
| `afa_fairvalue_change` | 可供出售金融资产公允价值变动损益 | 元 | `AFA_FAIRVALUE_CHANGE` | `AFA_FAIRVALUE_CHANGE` | `AFA_FAIRVALUE_CHANGE` | `AFA_FAIRVALUE_CHANGE` |
| `compensate_expense` | 赔付支出 | 元 |  |  | `COMPENSATE_EXPENSE` |  |
| `amortize_compensate_expense` | 摊回赔付支出 | 元 |  |  | `AMORTIZE_COMPENSATE_EXPENSE` |  |
| `extract_insurance_reserve` | 提取保险责任准备金 | 元 |  |  | `EXTRACT_INSURANCE_RESERVE` |  |
| `amortize_insurance_reserve` | 摊回保险责任准备金 | 元 |  |  | `AMORTIZE_INSURANCE_RESERVE` |  |
| `amortize_reinsure_expense` | 摊回分保费用 | 元 |  |  | `AMORTIZE_REINSURE_EXPENSE` |  |
| `agent_security_ni` | 代理买卖证券业务净收入 | 元 |  |  |  | `AGENT_SECURITY_NI` |
| `security_underwrite_ni` | 证券承销业务净收入 | 元 |  |  |  | `SECURITY_UNDERWRITE_NI` |
| `asset_manage_ni` | 受托客户资产管理业务净收入 | 元 |  |  |  | `ASSET_MANAGE_NI` |
| `finance_adviser_ni` | 财务顾问净收入 | 元 |  |  |  | `FINANCE_ADVISER_NI` |
| `recommend_ni` | 保荐业务净收入 | 元 |  |  |  | `RECOMMEND_NI` |
| `fund_manage_ni` | 基金管理业务净收入 | 元 |  |  |  | `FUND_MANAGE_NI` |
| `fund_sale_ni` | 基金销售业务净收入 | 元 |  |  |  | `FUND_SALE_NI` |
| `broker_ni` | 证券经纪业务净收入 | 元 |  |  |  | `BROKER_NI` |
| `commission_ni_other` | 手续费及佣金净收入其他项目 | 元 |  |  |  | `COMMISSION_NI_OTHER` |

## 现金流量表（cashflow）

| item_code | 名称 | 单位 | G | B | I | S |
|---|---|---|---|---|---|---|
| `net_cash_operate`\* | 经营活动产生的现金流量净额 | 元 | `NETCASH_OPERATE` | `NETCASH_OPERATE` | `NETCASH_OPERATE` | `NETCASH_OPERATE` |
| `net_cash_invest`\* | 投资活动产生的现金流量净额 | 元 | `NETCASH_INVEST` | `NETCASH_INVEST` | `NETCASH_INVEST` | `NETCASH_INVEST` |
| `net_cash_finance`\* | 筹资活动产生的现金流量净额 | 元 | `NETCASH_FINANCE` | `NETCASH_FINANCE` | `NETCASH_FINANCE` | `NETCASH_FINANCE` |
| `capex`\* | 购建固定资产、无形资产和其他长期资产支付的现金 | 元 | `CONSTRUCT_LONG_ASSET` | `CONSTRUCT_LONG_ASSET` | `CONSTRUCT_LONG_ASSET` | `CONSTRUCT_LONG_ASSET` |
| `end_cash`\* | 期末现金及现金等价物余额 | 元 | `END_CCE` | `END_CCE` | `END_CCE` | `END_CCE` |
| `sales_services` | 销售商品、提供劳务收到的现金 | 元 | `SALES_SERVICES` |  |  |  |
| `deposit_interbank_add` | 客户存款和同业存放款项净增加额 | 元 | `DEPOSIT_INTERBANK_ADD` |  | `DEPOSIT_INTERBANK_ADD` |  |
| `loan_pbc_add` | 向中央银行借款净增加额 | 元 | `LOAN_PBC_ADD` | `LOAN_PBC_ADD` |  |  |
| `ofi_bf_add` | 向其他金融机构拆入资金净增加额 | 元 | `OFI_BF_ADD` |  |  |  |
| `receive_origic_premium` | 收到原保险合同保费取得的现金 | 元 | `RECEIVE_ORIGIC_PREMIUM` |  | `RECEIVE_ORIGIC_PREMIUM` |  |
| `receive_reinsure_net` | 收到再保险业务现金净额 | 元 | `RECEIVE_REINSURE_NET` |  | `RECEIVE_REINSURE_NET` |  |
| `insured_invest_add` | 保户储金及投资款净增加额 | 元 | `INSURED_INVEST_ADD` |  | `INSURED_INVEST_ADD` |  |
| `disposal_tfa_add` | 处置交易性金融资产净增加额 | 元 | `DISPOSAL_TFA_ADD` |  |  | `DISPOSAL_TFA_ADD` |
| `receive_interest_commission` | 收取利息、手续费及佣金的现金 | 元 | `RECEIVE_INTEREST_COMMISSION` | `RECEIVE_INTEREST_COMMISSION` | `RECEIVE_INTEREST_COMMISSION` | `RECEIVE_INTEREST_COMMISSION` |
| `borrow_fund_add` | 拆入资金净增加额 | 元 | `BORROW_FUND_ADD` | `BORROW_FUND_ADD` |  | `BORROW_FUND_ADD` |
| `loan_advance_reduce` | 发放贷款及垫款的净减少额 | 元 | `LOAN_ADVANCE_REDUCE` |  |  |  |
| `repo_business_add` | 回购业务资金净增加额 | 元 | `REPO_BUSINESS_ADD` |  |  | `REPO_BUSINESS_ADD` |
| `receive_tax_refund` | 收到的税收返还 | 元 | `RECEIVE_TAX_REFUND` |  | `RECEIVE_TAX_REFUND` | `RECEIVE_TAX_REFUND` |
| `receive_other_operate` | 收到其他与经营活动有关的现金 | 元 | `RECEIVE_OTHER_OPERATE` | `RECEIVE_OTHER_OPERATE` | `RECEIVE_OTHER_OPERATE` | `RECEIVE_OTHER_OPERATE` |
| `operate_inflow_other` | 经营活动现金流入的其他项目 | 元 | `OPERATE_INFLOW_OTHER` | `OPERATE_INFLOW_OTHER` | `OPERATE_INFLOW_OTHER` | `OPERATE_INFLOW_OTHER` |
| `total_operate_inflow` | 经营活动现金流入小计 | 元 | `TOTAL_OPERATE_INFLOW` | `TOTAL_OPERATE_INFLOW` | `TOTAL_OPERATE_INFLOW` | `TOTAL_OPERATE_INFLOW` |
| `buy_services` | 购买商品、接受劳务支付的现金 | 元 | `BUY_SERVICES` |  |  |  |
| `loan_advance_add` | 客户贷款及垫款净增加额 | 元 | `LOAN_ADVANCE_ADD` | `LOAN_ADVANCE_ADD` | `LOAN_ADVANCE_ADD` |  |
| `pbc_interbank_add` | 存放中央银行和同业款项净增加额 | 元 | `PBC_INTERBANK_ADD` |  | `PBC_INTERBANK_ADD` |  |
| `pay_origic_compensate` | 支付原保险合同赔付等款项的现金 | 元 | `PAY_ORIGIC_COMPENSATE` |  | `PAY_ORIGIC_COMPENSATE` |  |
| `pay_interest_commission` | 支付利息、手续费及佣金的现金 | 元 | `PAY_INTEREST_COMMISSION` | `PAY_INTEREST_COMMISSION` | `PAY_INTEREST_COMMISSION` | `PAY_INTEREST_COMMISSION` |
| `pay_policy_bonus` | 支付保单红利的现金 | 元 | `PAY_POLICY_BONUS` |  | `PAY_POLICY_BONUS` |  |
| `pay_staff_cash` | 支付给职工以及为职工支付的现金 | 元 | `PAY_STAFF_CASH` | `PAY_STAFF_CASH` | `PAY_STAFF_CASH` | `PAY_STAFF_CASH` |
| `pay_all_tax` | 支付的各项税费 | 元 | `PAY_ALL_TAX` | `PAY_ALL_TAX` | `PAY_ALL_TAX` | `PAY_ALL_TAX` |
| `pay_other_operate` | 支付其他与经营活动有关的现金 | 元 | `PAY_OTHER_OPERATE` | `PAY_OTHER_OPERATE` | `PAY_OTHER_OPERATE` | `PAY_OTHER_OPERATE` |
| `operate_outflow_other` | 经营活动现金流出的其他项目 | 元 | `OPERATE_OUTFLOW_OTHER` | `OPERATE_OUTFLOW_OTHER` | `OPERATE_OUTFLOW_OTHER` | `OPERATE_OUTFLOW_OTHER` |
| `total_operate_outflow` | 经营活动现金流出小计 | 元 | `TOTAL_OPERATE_OUTFLOW` | `TOTAL_OPERATE_OUTFLOW` | `TOTAL_OPERATE_OUTFLOW` | `TOTAL_OPERATE_OUTFLOW` |
| `operate_netcash_other` | 经营活动产生的现金流量净额其他项目 | 元 | `OPERATE_NETCASH_OTHER` | `OPERATE_NETCASH_OTHER` | `OPERATE_NETCASH_OTHER` | `OPERATE_NETCASH_OTHER` |
| `withdraw_invest` | 收回投资收到的现金 | 元 | `WITHDRAW_INVEST` | `WITHDRAW_INVEST` | `WITHDRAW_INVEST` | `WITHDRAW_INVEST` |
| `receive_invest_income` | 取得投资收益收到的现金 | 元 | `RECEIVE_INVEST_INCOME` | `RECEIVE_INVEST_INCOME` | `RECEIVE_INVEST_INCOME` | `RECEIVE_INVEST_INCOME` |
| `disposal_long_asset` | 处置固定资产、无形资产和其他长期资产收回的现金净额 | 元 | `DISPOSAL_LONG_ASSET` | `DISPOSAL_LONG_ASSET` | `DISPOSAL_LONG_ASSET` | `DISPOSAL_LONG_ASSET` |
| `disposal_subsidiary_other` | 处置子公司及其他营业单位收到的现金 | 元 | `DISPOSAL_SUBSIDIARY_OTHER` |  | `DISPOSAL_SUBSIDIARY_OTHER` | `DISPOSAL_SUBSIDIARY_OTHER` |
| `reduce_pledge_timedeposits` | 减少质押和定期存款所收到的现金 | 元 | `REDUCE_PLEDGE_TIMEDEPOSITS` |  |  |  |
| `receive_other_invest` | 收到的其他与投资活动有关的现金 | 元 | `RECEIVE_OTHER_INVEST` | `RECEIVE_OTHER_INVEST` | `RECEIVE_OTHER_INVEST` | `RECEIVE_OTHER_INVEST` |
| `invest_inflow_other` | 投资活动现金流入的其他项目 | 元 | `INVEST_INFLOW_OTHER` | `INVEST_INFLOW_OTHER` | `INVEST_INFLOW_OTHER` | `INVEST_INFLOW_OTHER` |
| `total_invest_inflow` | 投资活动现金流入小计 | 元 | `TOTAL_INVEST_INFLOW` | `TOTAL_INVEST_INFLOW` | `TOTAL_INVEST_INFLOW` | `TOTAL_INVEST_INFLOW` |
| `invest_pay_cash` | 投资支付的现金 | 元 | `INVEST_PAY_CASH` | `INVEST_PAY_CASH` | `INVEST_PAY_CASH` | `INVEST_PAY_CASH` |
| `pledge_loan_add` | 质押贷款净增加额 | 元 | `PLEDGE_LOAN_ADD` |  |  |  |
| `obtain_subsidiary_other` | 取得子公司及其他营业单位支付的现金净额 | 元 | `OBTAIN_SUBSIDIARY_OTHER` | `OBTAIN_SUBSIDIARY_OTHER` |  | `OBTAIN_SUBSIDIARY_OTHER` |
| `add_pledge_timedeposits` | 增加质押和定期存款所支付的现金 | 元 | `ADD_PLEDGE_TIMEDEPOSITS` |  |  |  |
| `pay_other_invest` | 支付其他与投资活动有关的现金 | 元 | `PAY_OTHER_INVEST` | `PAY_OTHER_INVEST` | `PAY_OTHER_INVEST` | `PAY_OTHER_INVEST` |
| `invest_outflow_other` | 投资活动现金流出的其他项目 | 元 | `INVEST_OUTFLOW_OTHER` | `INVEST_OUTFLOW_OTHER` | `INVEST_OUTFLOW_OTHER` | `INVEST_OUTFLOW_OTHER` |
| `total_invest_outflow` | 投资活动现金流出小计 | 元 | `TOTAL_INVEST_OUTFLOW` | `TOTAL_INVEST_OUTFLOW` | `TOTAL_INVEST_OUTFLOW` | `TOTAL_INVEST_OUTFLOW` |
| `invest_netcash_other` | 投资活动产生的现金流量净额其他项目 | 元 | `INVEST_NETCASH_OTHER` | `INVEST_NETCASH_OTHER` | `INVEST_NETCASH_OTHER` | `INVEST_NETCASH_OTHER` |
| `accept_invest_cash` | 吸收投资收到的现金 | 元 | `ACCEPT_INVEST_CASH` | `ACCEPT_INVEST_CASH` | `ACCEPT_INVEST_CASH` | `ACCEPT_INVEST_CASH` |
| `subsidiary_accept_invest` | 子公司吸收少数股东投资收到的现金 | 元 | `SUBSIDIARY_ACCEPT_INVEST` | `SUBSIDIARY_ACCEPT_INVEST` |  | `SUBSIDIARY_ACCEPT_INVEST` |
| `receive_loan_cash` | 取得借款收到的现金 | 元 | `RECEIVE_LOAN_CASH` |  | `RECEIVE_LOAN_CASH` | `RECEIVE_LOAN_CASH` |
| `issue_bond` | 发行债券收到的现金 | 元 | `ISSUE_BOND` | `ISSUE_BOND` | `ISSUE_BOND` | `ISSUE_BOND` |
| `receive_other_finance` | 收到的其他与筹资活动有关的现金 | 元 | `RECEIVE_OTHER_FINANCE` | `RECEIVE_OTHER_FINANCE` | `RECEIVE_OTHER_FINANCE` | `RECEIVE_OTHER_FINANCE` |
| `finance_inflow_other` | 筹资活动现金流入的其他项目 | 元 | `FINANCE_INFLOW_OTHER` | `FINANCE_INFLOW_OTHER` | `FINANCE_INFLOW_OTHER` | `FINANCE_INFLOW_OTHER` |
| `total_finance_inflow` | 筹资活动现金流入小计 | 元 | `TOTAL_FINANCE_INFLOW` | `TOTAL_FINANCE_INFLOW` | `TOTAL_FINANCE_INFLOW` | `TOTAL_FINANCE_INFLOW` |
| `pay_debt_cash` | 偿还债务所支付的现金 | 元 | `PAY_DEBT_CASH` | `PAY_DEBT_CASH` | `PAY_DEBT_CASH` | `PAY_DEBT_CASH` |
| `assign_dividend_porfit` | 分配股利、利润或偿付利息支付的现金 | 元 | `ASSIGN_DIVIDEND_PORFIT` | `ASSIGN_DIVIDEND_PORFIT` | `ASSIGN_DIVIDEND_PORFIT` | `ASSIGN_DIVIDEND_PORFIT` |
| `subsidiary_pay_dividend` | 子公司支付给少数股东的股利、利润 | 元 | `SUBSIDIARY_PAY_DIVIDEND` |  |  | `SUBSIDIARY_PAY_DIVIDEND` |
| `buy_subsidiary_equity` | 购买子公司少数股权而支付的现金 | 元 | `BUY_SUBSIDIARY_EQUITY` |  |  |  |
| `pay_other_finance` | 支付的其他与筹资活动有关的现金 | 元 | `PAY_OTHER_FINANCE` | `PAY_OTHER_FINANCE` | `PAY_OTHER_FINANCE` | `PAY_OTHER_FINANCE` |
| `subsidiary_reduce_cash` | 子公司减资支付给少数股东的现金 | 元 | `SUBSIDIARY_REDUCE_CASH` |  |  |  |
| `finance_outflow_other` | 筹资活动现金流出的其他项目 | 元 | `FINANCE_OUTFLOW_OTHER` | `FINANCE_OUTFLOW_OTHER` | `FINANCE_OUTFLOW_OTHER` | `FINANCE_OUTFLOW_OTHER` |
| `total_finance_outflow` | 筹资活动现金流出小计 | 元 | `TOTAL_FINANCE_OUTFLOW` | `TOTAL_FINANCE_OUTFLOW` | `TOTAL_FINANCE_OUTFLOW` | `TOTAL_FINANCE_OUTFLOW` |
| `finance_netcash_other` | 筹资活动产生的现金流量净额其他项目 | 元 | `FINANCE_NETCASH_OTHER` | `FINANCE_NETCASH_OTHER` | `FINANCE_NETCASH_OTHER` | `FINANCE_NETCASH_OTHER` |
| `rate_change_effect` | 汇率变动对现金及现金等价物的影响 | 元 | `RATE_CHANGE_EFFECT` | `RATE_CHANGE_EFFECT` | `RATE_CHANGE_EFFECT` | `RATE_CHANGE_EFFECT` |
| `cce_add_other` | 现金及现金等价物净增加额其他项目 | 元 | `CCE_ADD_OTHER` | `CCE_ADD_OTHER` | `CCE_ADD_OTHER` | `CCE_ADD_OTHER` |
| `cce_add` | 现金及现金等价物净增加额 | 元 | `CCE_ADD` | `CCE_ADD` | `CCE_ADD` | `CCE_ADD` |
| `begin_cce` | 期初现金及现金等价物余额 | 元 | `BEGIN_CCE` | `BEGIN_CCE` | `BEGIN_CCE` | `BEGIN_CCE` |
| `end_cce_other` | 期末现金及现金等价物余额其他项目 | 元 | `END_CCE_OTHER` | `END_CCE_OTHER` | `END_CCE_OTHER` | `END_CCE_OTHER` |
| `netprofit` | 净利润 | 元 | `NETPROFIT` | `NETPROFIT` | `NETPROFIT` | `NETPROFIT` |
| `minority_interest` | 少数股东损益 | 元 | `MINORITY_INTEREST` |  |  |  |
| `asset_impairment` | 资产减值准备 | 元 | `ASSET_IMPAIRMENT` | `ASSET_IMPAIRMENT` | `ASSET_IMPAIRMENT` | `ASSET_IMPAIRMENT` |
| `fa_ir_depr` | 固定资产和投资性房地产折旧 | 元 | `FA_IR_DEPR` | `FA_IR_DEPR` | `FA_IR_DEPR` | `FA_IR_DEPR` |
| `oilgas_biology_depr` | 固定资产折旧、油气资产折耗、生产性生物资产折旧 | 元 | `OILGAS_BIOLOGY_DEPR` |  |  | `OILGAS_BIOLOGY_DEPR` |
| `ir_depr` | 投资性房地产折旧 | 元 | `IR_DEPR` |  |  |  |
| `ia_amortize` | 无形资产摊销 | 元 | `IA_AMORTIZE` | `IA_AMORTIZE` | `IA_AMORTIZE` | `IA_AMORTIZE` |
| `lpe_amortize` | 长期待摊费用摊销 | 元 | `LPE_AMORTIZE` | `LPE_AMORTIZE` | `LPE_AMORTIZE` | `LPE_AMORTIZE` |
| `defer_income_amortize` | 递延收益摊销 | 元 | `DEFER_INCOME_AMORTIZE` |  |  |  |
| `prepaid_expense_reduce` | 待摊费用的减少 | 元 | `PREPAID_EXPENSE_REDUCE` |  |  |  |
| `accrued_expense_add` | 预提费用的增加 | 元 | `ACCRUED_EXPENSE_ADD` |  |  |  |
| `disposal_longasset_loss` | 处置固定资产、无形资产和其他长期资产的损失 | 元 | `DISPOSAL_LONGASSET_LOSS` | `DISPOSAL_LONGASSET_LOSS` | `DISPOSAL_LONGASSET_LOSS` | `DISPOSAL_LONGASSET_LOSS` |
| `fa_scrap_loss` | 固定资产报废损失 | 元 | `FA_SCRAP_LOSS` | `FA_SCRAP_LOSS` |  | `FA_SCRAP_LOSS` |
| `fairvalue_change_loss` | 公允价值变动损失 | 元 | `FAIRVALUE_CHANGE_LOSS` | `FAIRVALUE_CHANGE_LOSS` | `FAIRVALUE_CHANGE_LOSS` | `FAIRVALUE_CHANGE_LOSS` |
| `finance_expense` | 财务费用 | 元 | `FINANCE_EXPENSE` |  |  | `FINANCE_EXPENSE` |
| `invest_loss` | 投资损失 | 元 | `INVEST_LOSS` | `INVEST_LOSS` | `INVEST_LOSS` | `INVEST_LOSS` |
| `defer_tax` | 递延所得税 | 元 | `DEFER_TAX` | `DEFER_TAX` | `DEFER_TAX` | `DEFER_TAX` |
| `dt_asset_reduce` | 递延所得税资产减少 | 元 | `DT_ASSET_REDUCE` | `DT_ASSET_REDUCE` | `DT_ASSET_REDUCE` | `DT_ASSET_REDUCE` |
| `dt_liab_add` | 递延所得税负债增加 | 元 | `DT_LIAB_ADD` | `DT_LIAB_ADD` | `DT_LIAB_ADD` | `DT_LIAB_ADD` |
| `predict_liab_add` | 预计负债的增加 | 元 | `PREDICT_LIAB_ADD` |  |  |  |
| `inventory_reduce` | 存货的减少 | 元 | `INVENTORY_REDUCE` | `INVENTORY_REDUCE` |  | `INVENTORY_REDUCE` |
| `operate_rece_reduce` | 经营性应收项目的减少 | 元 | `OPERATE_RECE_REDUCE` | `OPERATE_RECE_REDUCE` | `OPERATE_RECE_REDUCE` | `OPERATE_RECE_REDUCE` |
| `operate_payable_add` | 经营性应付项目的增加 | 元 | `OPERATE_PAYABLE_ADD` | `OPERATE_PAYABLE_ADD` | `OPERATE_PAYABLE_ADD` | `OPERATE_PAYABLE_ADD` |
| `other` | 其他 | 元 | `OTHER` | `OTHER` | `OTHER` | `OTHER` |
| `operate_netcash_othernote` | 经营活动产生的现金流量净额其他项目 | 元 | `OPERATE_NETCASH_OTHERNOTE` |  |  |  |
| `operate_netcash_balancenote` | 经营活动产生的现金流量净额平衡项目 | 元 | `OPERATE_NETCASH_BALANCENOTE` |  |  |  |
| `netcash_operatenote` | 经营活动产生的现金流量净额 | 元 | `NETCASH_OPERATENOTE` |  |  |  |
| `debt_transfer_capital` | 债务转为资本 | 元 | `DEBT_TRANSFER_CAPITAL` | `DEBT_TRANSFER_CAPITAL` | `DEBT_TRANSFER_CAPITAL` | `DEBT_TRANSFER_CAPITAL` |
| `convert_bond_1year` | 一年内到期的可转换公司债券 | 元 | `CONVERT_BOND_1YEAR` | `CONVERT_BOND_1YEAR` | `CONVERT_BOND_1YEAR` | `CONVERT_BOND_1YEAR` |
| `finlease_obtain_fa` | 融资租入固定资产 | 元 | `FINLEASE_OBTAIN_FA` | `FINLEASE_OBTAIN_FA` | `FINLEASE_OBTAIN_FA` | `FINLEASE_OBTAIN_FA` |
| `uninvolve_investfin_other` | 不涉及现金收支的投资和筹资活动金额其他项目 | 元 | `UNINVOLVE_INVESTFIN_OTHER` | `UNINVOLVE_INVESTFIN_OTHER` | `UNINVOLVE_INVESTFIN_OTHER` | `UNINVOLVE_INVESTFIN_OTHER` |
| `end_cash_excl_equivalents` | 现金的期末余额 | 元 | `END_CASH` | `END_CASH` | `END_CASH` | `END_CASH` |
| `begin_cash` | 现金的期初余额 | 元 | `BEGIN_CASH` | `BEGIN_CASH` | `BEGIN_CASH` | `BEGIN_CASH` |
| `end_cash_equivalents` | 现金等价物的期末余额 | 元 | `END_CASH_EQUIVALENTS` | `END_CASH_EQUIVALENTS` | `END_CASH_EQUIVALENTS` | `END_CASH_EQUIVALENTS` |
| `begin_cash_equivalents` | 现金等价物的期初余额 | 元 | `BEGIN_CASH_EQUIVALENTS` | `BEGIN_CASH_EQUIVALENTS` | `BEGIN_CASH_EQUIVALENTS` | `BEGIN_CASH_EQUIVALENTS` |
| `cce_add_othernote` | 现金及现金等价物净增加额其他项目 | 元 | `CCE_ADD_OTHERNOTE` |  |  |  |
| `cce_add_balancenote` | 现金及现金等价物净增加额平衡项目 | 元 | `CCE_ADD_BALANCENOTE` |  |  |  |
| `cce_addnote` | 现金及现金等价物的净增加额 | 元 | `CCE_ADDNOTE` |  |  |  |
| `deposit_iofi_other` | 客户存款和同业及其他金融机构存放款项净增加额 | 元 |  | `DEPOSIT_IOFI_OTHER` |  |  |
| `customer_deposit_add` | 客户存款净增加额 | 元 |  | `CUSTOMER_DEPOSIT_ADD` |  |  |
| `iofi_add` | 同业及其他金融机构存放款项净增加额 | 元 |  | `IOFI_ADD` |  |  |
| `pbc_iofi_reduce` | 存放中央银行和同业款项及其他金融机构净减少额 | 元 |  | `PBC_IOFI_REDUCE` |  |  |
| `deposit_pbc_reduce` | 存放中央银行款项净减少额 | 元 |  | `DEPOSIT_PBC_REDUCE` |  |  |
| `deposit_iofi_reduce` | 存放同业及其他金融机构款项净减少额 | 元 |  | `DEPOSIT_IOFI_REDUCE` |  |  |
| `borrow_repo_add` | 拆入资金及卖出回购金融资产款净增加额 | 元 |  | `BORROW_REPO_ADD` |  |  |
| `sell_repo_add` | 卖出回购金融资产款净增加额 | 元 |  | `SELL_REPO_ADD` |  |  |
| `lend_resale_reduce` | 拆出资金及买入返售金融资产净减少额 | 元 |  | `LEND_RESALE_REDUCE` |  |  |
| `lend_fund_reduce` | 拆出资金净减少额 | 元 |  | `LEND_FUND_REDUCE` |  |  |
| `buy_resale_reduce` | 买入返售金融资产净减少额 | 元 |  | `BUY_RESALE_REDUCE` |  |  |
| `net_cd` | 存款证净额 | 元 |  | `NET_CD` |  |  |
| `trade_finliab_add` | 交易性金融负债净增加额 | 元 |  | `TRADE_FINLIAB_ADD` |  |  |
| `trade_finasset_reduce` | 交易性金融资产净减少额 | 元 |  | `TRADE_FINASSET_REDUCE` | `TRADE_FINASSET_REDUCE` | `TRADE_FINASSET_REDUCE` |
| `receive_interest` | 收取利息的现金 | 元 |  | `RECEIVE_INTEREST` |  |  |
| `receive_commission` | 收取手续费及佣金的现金 | 元 |  | `RECEIVE_COMMISSION` |  |  |
| `disposal_mortgage_asset` | 处置抵债资产收到的现金 | 元 |  | `DISPOSAL_MORTGAGE_ASSET` |  |  |
| `withdraw_writeoff_loan` | 收回的已于以前年度核销的贷款 | 元 |  | `WITHDRAW_WRITEOFF_LOAN` |  |  |
| `loan_pbc_reduce` | 向中央银行借款净减少额 | 元 |  | `LOAN_PBC_REDUCE` |  |  |
| `pbc_iofi_add` | 存放中央银行和同业及其他金融机构款项净增加额 | 元 |  | `PBC_IOFI_ADD` |  |  |
| `deposit_pbc_add` | 存放中央银行款项净增加额 | 元 |  | `DEPOSIT_PBC_ADD` |  |  |
| `deposit_iofi_add` | 存放同业及其他金融机构款项净增加额 | 元 |  | `DEPOSIT_IOFI_ADD` |  |  |
| `interbank_other_reduce` | 同业及其他机构存放款减少净额 | 元 |  | `INTERBANK_OTHER_REDUCE` |  |  |
| `issued_cd_reduce` | 已发行存款证净减少额 | 元 |  | `ISSUED_CD_REDUCE` |  |  |
| `lend_resale_add` | 拆出资金及买入返售金融资产净增加额 | 元 |  | `LEND_RESALE_ADD` |  |  |
| `lend_fund_add` | 拆出资金净增加额 | 元 |  | `LEND_FUND_ADD` |  | `LEND_FUND_ADD` |
| `buy_resale_add` | 买入返售金融资产净增加额 | 元 |  | `BUY_RESALE_ADD` |  |  |
| `borrow_repo_reduce` | 拆入资金及卖出回购金融资产款净减少额 | 元 |  | `BORROW_REPO_REDUCE` |  |  |
| `borrow_fund_reduce` | 拆入资金净减少额 | 元 |  | `BORROW_FUND_REDUCE` |  | `BORROW_FUND_REDUCE` |
| `sell_repo_reduce` | 卖出回购金融资产净减少额 | 元 |  | `SELL_REPO_REDUCE` |  |  |
| `trade_finasset_add` | 交易性金融资产净增加额 | 元 |  | `TRADE_FINASSET_ADD` |  |  |
| `trade_finliab_reduce` | 交易性金融负债净减少额 | 元 |  | `TRADE_FINLIAB_REDUCE` |  |  |
| `pay_interest` | 支付利息的现金 | 元 |  | `PAY_INTEREST` |  |  |
| `pay_commission` | 支付手续费及佣金的现金 | 元 |  | `PAY_COMMISSION` |  |  |
| `buy_fin_lease` | 购买融资租赁资产支付的现金 | 元 |  | `BUY_FIN_LEASE` |  |  |
| `accounts_rece_add` | 应收账款净增加额 | 元 |  | `ACCOUNTS_RECE_ADD` |  |  |
| `receive_dividend_profit` | 分得股利或利润所收到的现金 | 元 |  | `RECEIVE_DIVIDEND_PROFIT` |  |  |
| `disposal_subsidiary_joint` | 处置子公司、联营企业及合营企业投资及其他企业收到的现金 | 元 |  | `DISPOSAL_SUBSIDIARY_JOINT` |  |  |
| `issue_subbond` | 发行次级债券所收到的现金 | 元 |  | `ISSUE_SUBBOND` |  |  |
| `issue_other_bond` | 发行其他债券所收到的现金 | 元 |  | `ISSUE_OTHER_BOND` |  |  |
| `issue_cd` | 发行存款证 | 元 |  | `ISSUE_CD` |  |  |
| `receive_add_equity` | 增加股本所收到的现金 | 元 |  | `RECEIVE_ADD_EQUITY` |  |  |
| `pay_bond_interest` | 偿付债券利息支付的现金 | 元 |  | `PAY_BOND_INTEREST` |  |  |
| `issue_shares_expense` | 股份发行支付的费用 | 元 |  | `ISSUE_SHARES_EXPENSE` |  |  |
| `provision_invest_impairment` | 计提投资减值准备 | 元 |  | `PROVISION_INVEST_IMPAIRMENT` |  |  |
| `transfer_invest_impairment` | 转回投资减值准备 | 元 |  | `TRANSFER_INVEST_IMPAIRMENT` |  |  |
| `provision_loan_impairment` | 计提贷款减值准备 | 元 |  | `PROVISION_LOAN_IMPAIRMENT` |  |  |
| `other_asset_impairment` | 计提其他资产减值准备 | 元 |  | `OTHER_ASSET_IMPAIRMENT` |  |  |
| `provision_predict_liab` | 计提预计负债 | 元 |  | `PROVISION_PREDICT_LIAB` | `PROVISION_PREDICT_LIAB` |  |
| `fixed_asset_depr` | 固定资产折旧 | 元 |  | `FIXED_ASSET_DEPR` | `FIXED_ASSET_DEPR` |  |
| `ia_lpe_amortize` | 无形资产及长期待摊费用等摊销 | 元 |  | `IA_LPE_AMORTIZE` | `IA_LPE_AMORTIZE` | `IA_LPE_AMORTIZE` |
| `longasset_amortize` | 长期资产摊销 | 元 |  | `LONGASSET_AMORTIZE` | `LONGASSET_AMORTIZE` | `LONGASSET_AMORTIZE` |
| `receive_writeoff` | 收到已核销款项 | 元 |  | `RECEIVE_WRITEOFF` |  |  |
| `exchange_loss` | 汇兑损失 | 元 |  | `EXCHANGE_LOSS` | `EXCHANGE_LOSS` | `EXCHANGE_LOSS` |
| `bond_interest_expense` | 发行债券利息支出 | 元 |  | `BOND_INTEREST_EXPENSE` |  |  |
| `loan_reduce` | 贷款的减少 | 元 |  | `LOAN_REDUCE` |  |  |
| `deposit_add` | 存款的增加 | 元 |  | `DEPOSIT_ADD` |  |  |
| `lend_add` | 拆借款项的净增加 | 元 |  | `LEND_ADD` |  |  |
| `finasset_reduce` | 金融性资产的减少 | 元 |  | `FINASSET_REDUCE` |  |  |
| `finliab_add` | 金融性负债的增加 | 元 |  | `FINLIAB_ADD` |  |  |
| `fboperate_netcash_other` | 经营活动产生的现金流量净额其他项目 | 元 |  | `FBOPERATE_NETCASH_OTHER` |  | `FBOPERATE_NETCASH_OTHER` |
| `fbnetcash_operate` | 经营活动产生的现金流量净额 | 元 |  | `FBNETCASH_OPERATE` |  | `FBNETCASH_OPERATE` |
| `fbcce_add_other` | 现金及现金等价物净增加额其他项目 | 元 |  | `FBCCE_ADD_OTHER` |  | `FBCCE_ADD_OTHER` |
| `fbcce_add` | 现金及现金等价物的净增加额 | 元 |  | `FBCCE_ADD` |  | `FBCCE_ADD` |
| `receive_trade_finasset` | 收到交易性金融资产现金净额 | 元 |  |  | `RECEIVE_TRADE_FINASSET` |  |
| `banksecurity_lend_add` | 银行业务及证券业务拆借资金净增加额 | 元 |  |  | `BANKSECURITY_LEND_ADD` |  |
| `pbc_interbank_reduce` | 存放中央银行和同业款项净减少额 | 元 |  |  | `PBC_INTERBANK_REDUCE` |  |
| `banksecurity_repo_add` | 银行及证券业务卖出回购资金净增加额 | 元 |  |  | `BANKSECURITY_REPO_ADD` |  |
| `banksecurity_resale_reduce` | 银行及证券业务买入返售资金净减少额 | 元 |  |  | `BANKSECURITY_RESALE_REDUCE` |  |
| `pay_reinsure` | 支付再保险业务现金净额 | 元 |  |  | `PAY_REINSURE` |  |
| `banksecurity_lend_reduce` | 银行业务及证券业务拆借资金净减少额 | 元 |  |  | `BANKSECURITY_LEND_REDUCE` |  |
| `banksecurity_resale_add` | 银行业务及证券业务买入返售资金净增加额 | 元 |  |  | `BANKSECURITY_RESALE_ADD` |  |
| `banksecurity_repo_reduce` | 银行业务及证券业务卖出回购资金净减少额 | 元 |  |  | `BANKSECURITY_REPO_REDUCE` |  |
| `insured_invest_reduce` | 保户储金及投资款净减少额 | 元 |  |  | `INSURED_INVEST_REDUCE` |  |
| `pay_trade_finasset` | 支付交易性金融资产现金净额 | 元 |  |  | `PAY_TRADE_FINASSET` |  |
| `receive_buy_resale` | 收到买入返售金融资产现金净额 | 元 |  |  | `RECEIVE_BUY_RESALE` | `RECEIVE_BUY_RESALE` |
| `insured_pla` | 保户质押贷款净增加额 | 元 |  |  | `INSURED_PLA` |  |
| `purchase_subsidiary_other` | 收购子公司及其他营业单位支付的现金净额 | 元 |  |  | `PURCHASE_SUBSIDIARY_OTHER` |  |
| `disposal_subsidiary_outflow` | 处置子公司及其他营业单位流出的现金净额 | 元 |  |  | `DISPOSAL_SUBSIDIARY_OUTFLOW` |  |
| `pay_buy_resale` | 支付买入返售金融资产现金净额 | 元 |  |  | `PAY_BUY_RESALE` | `PAY_BUY_RESALE` |
| `receive_sell_repo` | 收到卖出回购金融资产款现金净额 | 元 |  |  | `RECEIVE_SELL_REPO` |  |
| `pay_sell_repo` | 支付卖出回购金融资产款现金净额 | 元 |  |  | `PAY_SELL_REPO` |  |
| `extract_insurance_reserve` | 提取的保险责任准备金 | 元 |  |  | `EXTRACT_INSURANCE_RESERVE` |  |
| `extract_unexpire_reserve` | 提取的未到期的责任准备金 | 元 |  |  | `EXTRACT_UNEXPIRE_RESERVE` |  |
| `fb_operate_netcash_other` | 经营活动产生的现金流量净额其他项目 | 元 |  |  | `FB_OPERATE_NETCASH_OTHER` |  |
| `fb_netcash_operate` | 经营活动产生的现金流量净额 | 元 |  |  | `FB_NETCASH_OPERATE` |  |
| `fb_cce_add_other` | 现金及现金等价物净增加额其他项目 | 元 |  |  | `FB_CCE_ADD_OTHER` |  |
| `fb_cce_add` | 现金及现金等价物的净增加额 | 元 |  |  | `FB_CCE_ADD` |  |
| `otherfintool_add` | 购买、处置或发行其他金融工具净增加额 | 元 |  |  |  | `OTHERFINTOOL_ADD` |
| `underwrite_security` | 承销证券收到的现金净额 | 元 |  |  |  | `UNDERWRITE_SECURITY` |
| `receive_agent_trade` | 代理买卖证券收到的现金净额 | 元 |  |  |  | `RECEIVE_AGENT_TRADE` |
| `receive_agent_underwrite` | 代理承销证券收到的现金净额 | 元 |  |  |  | `RECEIVE_AGENT_UNDERWRITE` |
| `trade_settle_add` | 客户交易结算资金增加 | 元 |  |  |  | `TRADE_SETTLE_ADD` |
| `direct_invest_add` | 直接投资经营资金增加 | 元 |  |  |  | `DIRECT_INVEST_ADD` |
| `disposal_tfa_reduce` | 处置交易性金融资产的净减少额 | 元 |  |  |  | `DISPOSAL_TFA_REDUCE` |
| `otherfintool_reduce` | 购买、处置或发行其他金融工具净减少额 | 元 |  |  |  | `OTHERFINTOOL_REDUCE` |
| `trade_settle_reduce` | 客户交易结算资金减少 | 元 |  |  |  | `TRADE_SETTLE_REDUCE` |
| `direct_invest_reduce` | 直接投资经营资金减少 | 元 |  |  |  | `DIRECT_INVEST_REDUCE` |
| `repo_business_reduce` | 回购业务资金净减少额 | 元 |  |  |  | `REPO_BUSINESS_REDUCE` |
| `pay_agent_trade` | 代理买卖证券支付的现金净额（净减少额） | 元 |  |  |  | `PAY_AGENT_TRADE` |
| `disposal_afa_add` | 处置可供出售金融资产净增加额 | 元 |  |  |  | `DISPOSAL_AFA_ADD` |
| `disposal_afa_reduce` | 处置可供出售金融资产净减少额 | 元 |  |  |  | `DISPOSAL_AFA_REDUCE` |
| `afa_reduce` | 可供出售金融资产的减少 | 元 |  |  |  | `AFA_REDUCE` |

## 指标（indicator）

| item_code | 名称 | 单位 | 业绩报表字段 |
|---|---|---|---|
| `roe`\* | 加权净资产收益率 | % | `WEIGHTAVG_ROE` |
| `eps`\* | 基本每股收益 | 元/股 | `BASIC_EPS` |
| `eps_deducted`\* | 扣除非经常性损益后的基本每股收益 | 元/股 | `DEDUCT_BASIC_EPS` |
| `bps`\* | 每股净资产 | 元/股 | `BPS` |
| `gross_margin`\* | 销售毛利率 | % | `XSMLL` |
| `ocf_per_share`\* | 每股经营现金流量 | 元/股 | `MGJYXJJE` |
| `revenue_yoy`\* | 营业总收入同比增长 | % | `YSTZ` |
| `net_profit_yoy`\* | 归属净利润同比增长 | % | `SJLTZ` |
