"""The financial statement item dictionary: every ``item_code`` and where it comes from.

One entry per fact a ``financial_statement_items`` row can carry: its
statement, stable code, Chinese name, unit, and the field each source serves
it as. It is the data contract for the dataset's items; the docs table and the
F10 parser read it, and every writer's item map is tested against it.

**Where the statement items come from.** EastMoney's F10 statements
(datacenter ``RPT_F10_FINANCE_{G,B,I,S}{BALANCE,INCOME,CASHFLOW}``), one report
per statement family: general (G), bank (B), insurer (I), broker (S). The
dictionary holds every field that EastMoney's own F10 page names for at least
one family, measured 2026-11-27 on the FY2025 reports (6,708 general, 66 bank,
6 insurer and 58 broker A-share rows). Left out:

* ``*_YOY`` columns, which are EastMoney's year-on-year ratios of a field;
* the ``*_BALANCE`` 平衡项目, EastMoney's residual between a reported total
  and the items it lists, which is arithmetic on other rows, not a disclosure;
* 41 fields the page never names (mostly the 其他综合收益 breakdown and
  ``ACF_END_INCOME``), whose meaning would be a guess until a filing pins it.

**Codes.** The 30 codes the dataset has always held keep their meaning, and
that meaning differs by family exactly as the lake already stores it,
measured market-wide on FY2025: a bank's ``revenue`` is 营业收入
(``OPERATE_INCOME``; banks report no 营业总收入), a bank's or broker's
``manage_expense`` is 业务及管理费, a bank's ``monetary_funds`` is 现金及存放
中央银行款项 and a broker's ``accounts_receivable`` is 应收款项. Every other
code is the F10 field lower-cased, with EastMoney's two misspellings fixed
(``UNASSIGN_RPOFIT`` → ``unassign_profit``, ``*_PAYBALE`` → ``*_payable``),
and ``END_CASH`` (现金的期末余额) named ``end_cash_excl_equivalents`` because
the legacy ``end_cash`` is the closing cash *and equivalents*. A field maps to
at most one code in a family, so a general company's ``OPERATE_INCOME`` is
``operate_income`` while a bank's is ``revenue``.

The ``indicator`` items are per-share and ratio figures that only the results
report ``RPT_LICO_FN_CPD`` carries.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

#: F10 statement families, keyed by the letter in the report name.
FAMILIES: Mapping[str, str] = MappingProxyType(
    {"G": "general", "B": "bank", "I": "insurer", "S": "broker"}
)
#: The F10 report name of each statement type, before the family letter is inserted.
F10_REPORTS: Mapping[str, str] = MappingProxyType(
    {"balance": "BALANCE", "income": "INCOME", "cashflow": "CASHFLOW"}
)
STATEMENT_TYPES = ("balance", "income", "cashflow", "indicator")
UNITS = ("yuan", "yuan_per_share", "percent")


@dataclass(frozen=True)
class Item:
    """One fact of the dataset: ``(statement_type, item_code)``."""

    statement_type: str
    item_code: str
    name_zh: str
    unit: str
    #: F10 field per family letter; a family absent here never reports the item.
    f10: Mapping[str, str]
    #: The ``RPT_LICO_FN_CPD`` field, for the items the results report carries.
    lico: str | None = None

    @property
    def key(self) -> tuple[str, str]:
        return (self.statement_type, self.item_code)

    @property
    def kind(self) -> str:
        """``instant`` for a balance at the period end, ``duration`` for a flow over the period."""
        return "instant" if self.statement_type == "balance" else "duration"

    @property
    def families(self) -> tuple[str, ...]:
        return tuple(family for family in FAMILIES if family in self.f10)


def _fields(spec: str) -> Mapping[str, str]:
    """``"GIS:MONETARYFUNDS B:CASH_DEPOSIT_PBC"`` → ``{G: …, I: …, S: …, B: …}``."""
    out: dict[str, str] = {}
    for part in spec.split():
        families, field = part.split(":")
        for family in families:
            out[family] = field
    return MappingProxyType(out)


# (item_code, name, F10 fields), in the order EastMoney's F10 page lists them
# after the 30 codes the dataset already held.
_BALANCE = (
    ("monetary_funds", "货币资金", "GIS:MONETARYFUNDS B:CASH_DEPOSIT_PBC"),
    ("accounts_receivable", "应收账款", "GBI:ACCOUNTS_RECE S:RECEIVABLES"),
    ("inventory", "存货", "G:INVENTORY"),
    ("fixed_assets", "固定资产", "GBIS:FIXED_ASSET"),
    ("total_assets", "资产总计", "GBIS:TOTAL_ASSETS"),
    ("total_liabilities", "负债合计", "GBIS:TOTAL_LIABILITIES"),
    ("total_equity", "股东权益合计", "GBIS:TOTAL_EQUITY"),
    ("settle_excess_reserve", "结算备付金", "GIS:SETTLE_EXCESS_RESERVE"),
    ("lend_fund", "拆出资金", "GBIS:LEND_FUND"),
    ("trade_finasset_notfvtpl", "交易性金融资产", "GBIS:TRADE_FINASSET_NOTFVTPL"),
    ("fin_fund", "融出资金", "GS:FIN_FUND"),
    ("fvtpl_finasset", "以公允价值计量且其变动计入当期损益的金融资产", "GBIS:FVTPL_FINASSET"),
    ("trade_finasset", "交易性金融资产", "GBIS:TRADE_FINASSET"),
    (
        "appoint_fvtpl_finasset",
        "指定以公允价值计量且其变动计入当期损益的金融资产",
        "GBIS:APPOINT_FVTPL_FINASSET",
    ),
    ("derive_finasset", "衍生金融资产", "GBIS:DERIVE_FINASSET"),
    ("note_accounts_rece", "应收票据及应收账款", "G:NOTE_ACCOUNTS_RECE"),
    ("note_rece", "应收票据", "GBIS:NOTE_RECE"),
    ("finance_rece", "应收款项融资", "GBIS:FINANCE_RECE"),
    ("prepayment", "预付款项", "G:PREPAYMENT"),
    ("premium_rece", "应收保费", "GI:PREMIUM_RECE"),
    ("reinsure_rece", "应收分保账款", "GI:REINSURE_RECE"),
    ("rc_reserve_rece", "应收分保合同准备金", "GI:RC_RESERVE_RECE"),
    ("total_other_rece", "其他应收款合计", "G:TOTAL_OTHER_RECE"),
    ("interest_rece", "应收利息", "GBIS:INTEREST_RECE"),
    ("dividend_rece", "应收股利", "GS:DIVIDEND_RECE"),
    ("other_rece", "其他应收款", "GI:OTHER_RECE"),
    ("export_refund_rece", "应收出口退税", "G:EXPORT_REFUND_RECE"),
    ("subsidy_rece", "应收补贴款", "G:SUBSIDY_RECE"),
    ("internal_rece", "内部应收款", "G:INTERNAL_RECE"),
    ("buy_resale_finasset", "买入返售金融资产", "GBIS:BUY_RESALE_FINASSET"),
    ("amortize_cost_finasset", "以摊余成本计量的金融资产", "GBIS:AMORTIZE_COST_FINASSET"),
    ("fvtoci_finasset", "以公允价值计量且其变动计入其他综合收益的金融资产", "GBIS:FVTOCI_FINASSET"),
    ("contract_asset", "合同资产", "G:CONTRACT_ASSET"),
    ("holdsale_asset", "持有待售资产", "GBIS:HOLDSALE_ASSET"),
    ("noncurrent_asset_1year", "一年内到期的非流动资产", "G:NONCURRENT_ASSET_1YEAR"),
    ("other_current_asset", "其他流动资产", "G:OTHER_CURRENT_ASSET"),
    ("current_asset_other", "流动资产其他项目", "G:CURRENT_ASSET_OTHER"),
    ("total_current_assets", "流动资产合计", "G:TOTAL_CURRENT_ASSETS"),
    ("loan_advance", "发放贷款及垫款", "GBI:LOAN_ADVANCE"),
    ("creditor_invest", "债权投资", "GBIS:CREDITOR_INVEST"),
    (
        "amortize_cost_ncfinasset",
        "以摊余成本计量的金融资产（非流动）",
        "G:AMORTIZE_COST_NCFINASSET",
    ),
    ("other_creditor_invest", "其他债权投资", "GBIS:OTHER_CREDITOR_INVEST"),
    (
        "fvtoci_ncfinasset",
        "以公允价值计量且其变动计入其他综合收益的金融资产（非流动）",
        "G:FVTOCI_NCFINASSET",
    ),
    ("available_sale_finasset", "可供出售金融资产", "GBIS:AVAILABLE_SALE_FINASSET"),
    ("hold_maturity_invest", "持有至到期投资", "GBIS:HOLD_MATURITY_INVEST"),
    ("long_rece", "长期应收款", "G:LONG_RECE"),
    ("long_equity_invest", "长期股权投资", "GBIS:LONG_EQUITY_INVEST"),
    ("other_equity_invest", "其他权益工具投资", "GBIS:OTHER_EQUITY_INVEST"),
    ("other_noncurrent_finasset", "其他非流动金融资产", "G:OTHER_NONCURRENT_FINASSET"),
    ("invest_realestate", "投资性房地产", "GBIS:INVEST_REALESTATE"),
    ("cip", "在建工程", "GBIS:CIP"),
    ("useright_asset", "使用权资产", "GBIS:USERIGHT_ASSET"),
    ("project_material", "工程物资", "G:PROJECT_MATERIAL"),
    ("fixed_asset_disposal", "固定资产清理", "G:FIXED_ASSET_DISPOSAL"),
    ("productive_biology_asset", "生产性生物资产", "G:PRODUCTIVE_BIOLOGY_ASSET"),
    ("oil_gas_asset", "油气资产", "G:OIL_GAS_ASSET"),
    ("intangible_asset", "无形资产", "GBIS:INTANGIBLE_ASSET"),
    ("develop_expense", "开发支出", "G:DEVELOP_EXPENSE"),
    ("goodwill", "商誉", "GBIS:GOODWILL"),
    ("long_prepaid_expense", "长期待摊费用", "GBIS:LONG_PREPAID_EXPENSE"),
    ("defer_tax_asset", "递延所得税资产", "GBIS:DEFER_TAX_ASSET"),
    ("other_noncurrent_asset", "其他非流动资产", "G:OTHER_NONCURRENT_ASSET"),
    ("noncurrent_asset_other", "非流动资产其他项目", "G:NONCURRENT_ASSET_OTHER"),
    ("total_noncurrent_assets", "非流动资产合计", "G:TOTAL_NONCURRENT_ASSETS"),
    ("asset_other", "资产其他项目", "GBIS:ASSET_OTHER"),
    ("short_loan", "短期借款", "GIS:SHORT_LOAN"),
    ("loan_pbc", "向中央银行借款", "GB:LOAN_PBC"),
    ("accept_deposit_interbank", "吸收存款及同业存放", "G:ACCEPT_DEPOSIT_INTERBANK"),
    ("borrow_fund", "拆入资金", "GBIS:BORROW_FUND"),
    ("trade_finliab_notfvtpl", "交易性金融负债", "GBIS:TRADE_FINLIAB_NOTFVTPL"),
    ("fvtpl_finliab", "以公允价值计量且其变动计入当期损益的金融负债", "GBIS:FVTPL_FINLIAB"),
    ("trade_finliab", "交易性金融负债", "GBIS:TRADE_FINLIAB"),
    (
        "appoint_fvtpl_finliab",
        "指定以公允价值计量且其变动计入当期损益的金融负债",
        "GBIS:APPOINT_FVTPL_FINLIAB",
    ),
    ("derive_finliab", "衍生金融负债", "GBIS:DERIVE_FINLIAB"),
    ("note_accounts_payable", "应付票据及应付账款", "G:NOTE_ACCOUNTS_PAYABLE"),
    ("note_payable", "应付票据", "GBIS:NOTE_PAYABLE"),
    ("accounts_payable", "应付账款", "GBIS:ACCOUNTS_PAYABLE"),
    ("advance_receivables", "预收款项", "G:ADVANCE_RECEIVABLES"),
    ("contract_liab", "合同负债", "G:CONTRACT_LIAB"),
    ("sell_repo_finasset", "卖出回购金融资产款", "GBIS:SELL_REPO_FINASSET"),
    ("fee_commission_payable", "应付手续费及佣金", "GI:FEE_COMMISSION_PAYABLE"),
    ("staff_salary_payable", "应付职工薪酬", "GBIS:STAFF_SALARY_PAYABLE"),
    ("tax_payable", "应交税费", "GBIS:TAX_PAYABLE"),
    ("total_other_payable", "其他应付款合计", "G:TOTAL_OTHER_PAYABLE"),
    ("interest_payable", "应付利息", "GBIS:INTEREST_PAYABLE"),
    ("dividend_payable", "应付股利", "GBIS:DIVIDEND_PAYABLE"),
    ("other_payable", "其他应付款", "GI:OTHER_PAYABLE"),
    ("reinsure_payable", "应付分保账款", "GI:REINSURE_PAYABLE"),
    ("internal_payable", "内部应付款", "G:INTERNAL_PAYABLE"),
    ("predict_current_liab", "预计流动负债", "G:PREDICT_CURRENT_LIAB"),
    ("insurance_contract_reserve", "保险合同准备金", "GI:INSURANCE_CONTRACT_RESERVE"),
    ("agent_trade_security", "代理买卖证券款", "GIS:AGENT_TRADE_SECURITY"),
    ("agent_underwrite_security", "代理承销证券款", "GS:AGENT_UNDERWRITE_SECURITY"),
    ("amortize_cost_finliab", "以摊余成本计量的金融负债", "GBIS:AMORTIZE_COST_FINLIAB"),
    ("short_bond_payable", "应付短期债券", "G:SHORT_BOND_PAYABLE"),
    ("holdsale_liab", "持有待售负债", "GBIS:HOLDSALE_LIAB"),
    ("noncurrent_liab_1year", "一年内到期的非流动负债", "G:NONCURRENT_LIAB_1YEAR"),
    ("other_current_liab", "其他流动负债", "G:OTHER_CURRENT_LIAB"),
    ("current_liab_other", "流动负债其他项目", "G:CURRENT_LIAB_OTHER"),
    ("total_current_liab", "流动负债合计", "G:TOTAL_CURRENT_LIAB"),
    ("long_loan", "长期借款", "GIS:LONG_LOAN"),
    ("amortize_cost_ncfinliab", "以摊余成本计量的金融负债（非流动）", "G:AMORTIZE_COST_NCFINLIAB"),
    ("bond_payable", "应付债券", "GBIS:BOND_PAYABLE"),
    ("preferred_shares_payable", "优先股(应付债券)", "GBIS:PREFERRED_SHARES_PAYBALE"),
    ("perpetual_bond_payable", "永续债", "GBIS:PERPETUAL_BOND_PAYBALE"),
    ("lease_liab", "租赁负债", "GBIS:LEASE_LIAB"),
    ("long_payable", "长期应付款", "G:LONG_PAYABLE"),
    ("long_staffsalary_payable", "长期应付职工薪酬", "G:LONG_STAFFSALARY_PAYABLE"),
    ("special_payable", "专项应付款", "G:SPECIAL_PAYABLE"),
    ("predict_liab", "预计负债", "GBIS:PREDICT_LIAB"),
    ("defer_income", "递延收益", "G:DEFER_INCOME"),
    ("defer_tax_liab", "递延所得税负债", "GBIS:DEFER_TAX_LIAB"),
    ("other_noncurrent_liab", "其他非流动负债", "G:OTHER_NONCURRENT_LIAB"),
    ("noncurrent_liab_other", "非流动负债其他项目", "G:NONCURRENT_LIAB_OTHER"),
    ("total_noncurrent_liab", "非流动负债合计", "G:TOTAL_NONCURRENT_LIAB"),
    ("liab_other", "负债其他项目", "GBIS:LIAB_OTHER"),
    ("share_capital", "实收资本（或股本）", "GBIS:SHARE_CAPITAL"),
    ("other_equity_tool", "其他权益工具", "GBIS:OTHER_EQUITY_TOOL"),
    ("preferred_shares", "优先股", "GBIS:PREFERRED_SHARES"),
    ("perpetual_bond", "永续债", "GBIS:PERPETUAL_BOND"),
    ("other_equity_other", "其他权益工具", "GBIS:OTHER_EQUITY_OTHER"),
    ("capital_reserve", "资本公积", "GBIS:CAPITAL_RESERVE"),
    ("treasury_shares", "库存股", "GBS:TREASURY_SHARES"),
    ("other_compre_income", "其他综合收益", "GBIS:OTHER_COMPRE_INCOME"),
    ("special_reserve", "专项储备", "G:SPECIAL_RESERVE"),
    ("surplus_reserve", "盈余公积", "GBIS:SURPLUS_RESERVE"),
    ("general_risk_reserve", "一般风险准备", "GBIS:GENERAL_RISK_RESERVE"),
    ("unconfirm_invest_loss", "未确定的投资损失", "G:UNCONFIRM_INVEST_LOSS"),
    ("unassign_profit", "未分配利润", "GBIS:UNASSIGN_RPOFIT"),
    ("assign_cash_dividend", "拟分配现金股利", "G:ASSIGN_CASH_DIVIDEND"),
    ("convert_diff", "外币报表折算差额", "GBIS:CONVERT_DIFF"),
    ("parent_equity_other", "归属于母公司股东权益其他项目", "GBIS:PARENT_EQUITY_OTHER"),
    ("total_parent_equity", "归属于母公司股东权益总计", "GBIS:TOTAL_PARENT_EQUITY"),
    ("minority_equity", "少数股东权益", "GBIS:MINORITY_EQUITY"),
    ("equity_other", "股东权益其他项目", "GBIS:EQUITY_OTHER"),
    ("liab_equity_other", "负债和股东权益其他项目", "GBIS:LIAB_EQUITY_OTHER"),
    ("total_liab_equity", "负债和股东权益总计", "GBIS:TOTAL_LIAB_EQUITY"),
    ("deposit_interbank", "存放同业款项", "B:DEPOSIT_INTERBANK"),
    ("precious_metal", "贵金属", "B:PRECIOUS_METAL"),
    ("invest_rece", "应收款项类投资", "BI:INVEST_RECE"),
    ("invest_subsidiary", "对子公司的投资", "B:INVEST_SUBSIDIARY"),
    ("invest_joint", "对联营和合营企业的投资", "B:INVEST_JOINT"),
    ("pend_mortgage_asset", "待处理抵债资产", "B:PEND_MORTGAGE_ASSET"),
    ("mortgage_asset_impairment", "抵债资产减值准备", "B:MORTGAGE_ASSET_IMPAIRMENT"),
    ("net_pendmortgage_asset", "待处理抵债资产净额", "B:NET_PENDMORTGAGE_ASSET"),
    ("other_asset", "其他资产", "BIS:OTHER_ASSET"),
    ("iofi_deposit", "同业及其他金融机构存放款项", "BI:IOFI_DEPOSIT"),
    ("accept_deposit", "吸收存款", "BI:ACCEPT_DEPOSIT"),
    ("outward_remit", "汇出汇款", "B:OUTWARD_REMIT"),
    ("cd_note_payable", "存款证及应付票据", "B:CD_NOTE_PAYABLE"),
    ("deposit_certificate", "存款证", "B:DEPOSIT_CERTIFICATE"),
    ("subbond_payable", "应付次级债券", "BI:SUBBOND_PAYABLE"),
    ("other_liab", "其他负债", "BIS:OTHER_LIAB"),
    ("invest_revalue_reserve", "投资重估储备", "B:INVEST_REVALUE_RESERVE"),
    ("hedge_reserve", "套期储备", "B:HEDGE_RESERVE"),
    ("advice_assign_dividend", "建议分派股利", "B:ADVICE_ASSIGN_DIVIDEND"),
    ("rud_reserve_rece", "应收分保未到期责任准备金", "I:RUD_RESERVE_RECE"),
    ("ruc_reserve_rece", "应收分保未决赔偿准备金", "I:RUC_RESERVE_RECE"),
    ("rld_reserve_rece", "应收分保寿险责任准备金", "I:RLD_RESERVE_RECE"),
    ("rhd_reserve_rece", "应收分保长期健康险责任准备金", "I:RHD_RESERVE_RECE"),
    ("insured_pledge_loan", "保户质押贷款", "I:INSURED_PLEDGE_LOAN"),
    ("refund_deposit_pay", "存出保证金", "IS:REFUND_DEPOSIT_PAY"),
    ("creditor_plan_invest", "债权计划投资", "I:CREDITOR_PLAN_INVEST"),
    ("time_deposit", "定期存款", "I:TIME_DEPOSIT"),
    ("refund_capital_deposit", "存出资本保证金", "I:REFUND_CAPITAL_DEPOSIT"),
    ("ind_acc_asset", "独立账户资产", "I:IND_ACC_ASSET"),
    ("refund_deposit_rece", "存入保证金", "I:REFUND_DEPOSIT_RECE"),
    ("advance_rece", "预收账款", "I:ADVANCE_RECE"),
    ("advance_premium", "预收保费", "I:ADVANCE_PREMIUM"),
    ("compensate_payable", "应付赔付款", "I:COMPENSATE_PAYABLE"),
    ("policy_bonus_payable", "应付保单红利", "I:POLICY_BONUS_PAYABLE"),
    ("insured_deposit_invest", "保户储金及投资款", "I:INSURED_DEPOSIT_INVEST"),
    ("ud_reserve", "未到期责任准备金", "I:UD_RESERVE"),
    ("uc_reserve", "未决赔款准备金", "I:UC_RESERVE"),
    ("ld_reserve", "寿险责任准备金", "I:LD_RESERVE"),
    ("hd_reserve", "长期健康险责任准备金", "I:HD_RESERVE"),
    ("ind_acc_liab", "独立账户负债", "I:IND_ACC_LIAB"),
    ("customer_deposit", "客户资金存款", "S:CUSTOMER_DEPOSIT"),
    ("customer_credit_deposit", "客户信用资金存款", "S:CUSTOMER_CREDIT_DEPOSIT"),
    ("customer_excess_reserve", "客户备付金", "S:CUSTOMER_EXCESS_RESERVE"),
    ("credit_excess_reserve", "信用备付金", "S:CREDIT_EXCESS_RESERVE"),
    ("fin_security", "融出证券", "S:FIN_SECURITY"),
    ("trade_seat_fee", "交易席位费", "S:TRADE_SEAT_FEE"),
    ("pledge_loan", "质押借款", "S:PLEDGE_LOAN"),
    ("short_fin_payable", "应付短期融资款", "GBIS:SHORT_FIN_PAYABLE"),
    ("credit_agent_security", "信用交易代理买卖证券款", "S:CREDIT_AGENT_SECURITY"),
    ("trade_risk_reserve", "交易风险准备", "S:TRADE_RISK_RESERVE"),
)
_INCOME = (
    ("revenue", "营业总收入", "G:TOTAL_OPERATE_INCOME BIS:OPERATE_INCOME"),
    ("operating_cost", "营业成本", "G:OPERATE_COST"),
    ("sale_expense", "销售费用", "G:SALE_EXPENSE"),
    ("manage_expense", "管理费用", "G:MANAGE_EXPENSE BIS:BUSINESS_MANAGE_EXPENSE"),
    ("finance_expense", "财务费用", "GI:FINANCE_EXPENSE"),
    ("operating_profit", "营业利润", "GBIS:OPERATE_PROFIT"),
    ("total_profit", "利润总额", "GBIS:TOTAL_PROFIT"),
    ("income_tax", "所得税", "GBIS:INCOME_TAX"),
    ("net_profit", "归属于母公司股东的净利润", "GBIS:PARENT_NETPROFIT"),
    (
        "net_profit_deducted",
        "扣除非经常性损益后的归属于母公司股东的净利润",
        "GBIS:DEDUCT_PARENT_NETPROFIT",
    ),
    ("operate_income", "营业收入", "G:OPERATE_INCOME"),
    ("interest_income", "利息收入", "GB:INTEREST_INCOME"),
    ("earned_premium", "已赚保费", "GI:EARNED_PREMIUM"),
    ("fee_commission_income", "手续费及佣金收入", "GB:FEE_COMMISSION_INCOME"),
    ("other_business_income", "其他业务收入", "GBIS:OTHER_BUSINESS_INCOME"),
    ("toi_other", "营业总收入其他项目", "G:TOI_OTHER"),
    ("total_operate_cost", "营业总成本", "G:TOTAL_OPERATE_COST"),
    ("interest_expense", "利息支出", "GBI:INTEREST_EXPENSE"),
    ("fee_commission_expense", "手续费及佣金支出", "GBI:FEE_COMMISSION_EXPENSE"),
    ("surrender_value", "退保金", "GI:SURRENDER_VALUE"),
    ("net_compensate_expense", "赔付支出净额", "G:NET_COMPENSATE_EXPENSE"),
    ("net_contract_reserve", "提取保险合同准备金净额", "G:NET_CONTRACT_RESERVE"),
    ("policy_bonus_expense", "保单红利支出", "GI:POLICY_BONUS_EXPENSE"),
    ("reinsure_expense", "分保费用", "GI:REINSURE_EXPENSE"),
    ("other_business_cost", "其他业务成本", "GBIS:OTHER_BUSINESS_COST"),
    ("operate_tax_add", "税金及附加", "GBIS:OPERATE_TAX_ADD"),
    ("research_expense", "研发费用", "G:RESEARCH_EXPENSE"),
    ("fe_interest_expense", "利息费用", "G:FE_INTEREST_EXPENSE"),
    ("fe_interest_income", "利息收入", "G:FE_INTEREST_INCOME"),
    ("asset_impairment_loss", "资产减值损失", "GBIS:ASSET_IMPAIRMENT_LOSS"),
    ("credit_impairment_loss", "信用减值损失", "GBIS:CREDIT_IMPAIRMENT_LOSS"),
    ("toc_other", "营业总成本其他项目", "G:TOC_OTHER"),
    ("fairvalue_change_income", "公允价值变动收益", "GBS:FAIRVALUE_CHANGE_INCOME"),
    ("invest_income", "投资收益", "GBIS:INVEST_INCOME"),
    ("invest_joint_income", "对联营企业和合营企业的投资收益", "GBIS:INVEST_JOINT_INCOME"),
    ("net_exposure_income", "净敞口套期收益", "G:NET_EXPOSURE_INCOME"),
    ("exchange_income", "汇兑收益", "GBIS:EXCHANGE_INCOME"),
    ("asset_disposal_income", "资产处置收益", "GBIS:ASSET_DISPOSAL_INCOME"),
    ("asset_impairment_income", "资产减值损失(新)", "G:ASSET_IMPAIRMENT_INCOME"),
    ("credit_impairment_income", "信用减值损失(新)", "G:CREDIT_IMPAIRMENT_INCOME"),
    ("other_income", "其他收益", "GBIS:OTHER_INCOME"),
    ("operate_profit_other", "营业利润其他项目", "GBIS:OPERATE_PROFIT_OTHER"),
    ("nonbusiness_income", "营业外收入", "GBIS:NONBUSINESS_INCOME"),
    ("noncurrent_disposal_income", "非流动资产处置利得", "GBIS:NONCURRENT_DISPOSAL_INCOME"),
    ("nonbusiness_expense", "营业外支出", "GBIS:NONBUSINESS_EXPENSE"),
    ("noncurrent_disposal_loss", "非流动资产处置净损失", "GBIS:NONCURRENT_DISPOSAL_LOSS"),
    ("effect_tp_other", "影响利润总额的其他项目", "GBIS:EFFECT_TP_OTHER"),
    ("effect_netprofit_other", "影响净利润的其他项目", "GBIS:EFFECT_NETPROFIT_OTHER"),
    ("unconfirm_invest_loss", "未确认投资损失", "G:UNCONFIRM_INVEST_LOSS"),
    ("netprofit", "净利润", "GBIS:NETPROFIT"),
    ("precombine_profit", "被合并方在合并前实现利润", "G:PRECOMBINE_PROFIT"),
    ("continued_netprofit", "持续经营净利润", "GBIS:CONTINUED_NETPROFIT"),
    ("discontinued_netprofit", "终止经营净利润", "GBIS:DISCONTINUED_NETPROFIT"),
    ("minority_interest", "少数股东损益", "GBIS:MINORITY_INTEREST"),
    ("netprofit_other", "净利润其他项目", "GBIS:NETPROFIT_OTHER"),
    ("basic_eps", "基本每股收益", "GBIS:BASIC_EPS"),
    ("diluted_eps", "稀释每股收益", "GBIS:DILUTED_EPS"),
    ("other_compre_income", "其他综合收益", "GBIS:OTHER_COMPRE_INCOME"),
    ("parent_oci", "归属于母公司股东的其他综合收益", "GBIS:PARENT_OCI"),
    ("minority_oci", "归属于少数股东的其他综合收益", "GBIS:MINORITY_OCI"),
    ("total_compre_income", "综合收益总额", "GBIS:TOTAL_COMPRE_INCOME"),
    ("parent_tci", "归属于母公司股东的综合收益总额", "GBIS:PARENT_TCI"),
    ("minority_tci", "归属于少数股东的综合收益总额", "GBIS:MINORITY_TCI"),
    ("interest_ni", "利息净收入", "BS:INTEREST_NI"),
    ("fee_commission_ni", "手续费及佣金净收入", "BS:FEE_COMMISSION_NI"),
    ("operate_income_other", "营业收入其他项目", "BIS:OPERATE_INCOME_OTHER"),
    ("operate_expense", "营业支出", "BIS:OPERATE_EXPENSE"),
    ("operate_expense_other", "营业支出其他项目", "BIS:OPERATE_EXPENSE_OTHER"),
    ("insurance_income", "保险业务收入", "I:INSURANCE_INCOME"),
    ("reinsure_income", "保险业务收入-分保费收入", "I:REINSURE_INCOME"),
    ("reinsure_premium", "分出保费", "I:REINSURE_PREMIUM"),
    ("extract_unexpire_reserve", "提取未到期责任准备金", "I:EXTRACT_UNEXPIRE_RESERVE"),
    ("bank_interest_ni", "银行业务利息净收入", "I:BANK_INTEREST_NI"),
    ("bank_interest_income", "银行业务利息收入", "I:BANK_INTEREST_INCOME"),
    ("bank_interest_expense", "银行业务利息支出", "I:BANK_INTEREST_EXPENSE"),
    ("uninsurance_cni", "非保险业务手续费及佣金净收入", "I:UNINSURANCE_CNI"),
    ("uninsurance_ci", "非保险业务手续费及佣金收入", "I:UNINSURANCE_CI"),
    ("uninsurance_ce", "非保险业务手续费及佣金支出", "I:UNINSURANCE_CE"),
    ("fairvalue_change", "公允价值变动损益", "I:FAIRVALUE_CHANGE"),
    ("afa_fairvalue_change", "可供出售金融资产公允价值变动损益", "GBIS:AFA_FAIRVALUE_CHANGE"),
    ("compensate_expense", "赔付支出", "I:COMPENSATE_EXPENSE"),
    ("amortize_compensate_expense", "摊回赔付支出", "I:AMORTIZE_COMPENSATE_EXPENSE"),
    ("extract_insurance_reserve", "提取保险责任准备金", "I:EXTRACT_INSURANCE_RESERVE"),
    ("amortize_insurance_reserve", "摊回保险责任准备金", "I:AMORTIZE_INSURANCE_RESERVE"),
    ("amortize_reinsure_expense", "摊回分保费用", "I:AMORTIZE_REINSURE_EXPENSE"),
    ("agent_security_ni", "代理买卖证券业务净收入", "S:AGENT_SECURITY_NI"),
    ("security_underwrite_ni", "证券承销业务净收入", "S:SECURITY_UNDERWRITE_NI"),
    ("asset_manage_ni", "受托客户资产管理业务净收入", "S:ASSET_MANAGE_NI"),
    ("finance_adviser_ni", "财务顾问净收入", "S:FINANCE_ADVISER_NI"),
    ("recommend_ni", "保荐业务净收入", "S:RECOMMEND_NI"),
    ("fund_manage_ni", "基金管理业务净收入", "S:FUND_MANAGE_NI"),
    ("fund_sale_ni", "基金销售业务净收入", "S:FUND_SALE_NI"),
    ("broker_ni", "证券经纪业务净收入", "S:BROKER_NI"),
    ("commission_ni_other", "手续费及佣金净收入其他项目", "S:COMMISSION_NI_OTHER"),
)
_CASHFLOW = (
    ("net_cash_operate", "经营活动产生的现金流量净额", "GBIS:NETCASH_OPERATE"),
    ("net_cash_invest", "投资活动产生的现金流量净额", "GBIS:NETCASH_INVEST"),
    ("net_cash_finance", "筹资活动产生的现金流量净额", "GBIS:NETCASH_FINANCE"),
    ("capex", "购建固定资产、无形资产和其他长期资产支付的现金", "GBIS:CONSTRUCT_LONG_ASSET"),
    ("end_cash", "期末现金及现金等价物余额", "GBIS:END_CCE"),
    ("sales_services", "销售商品、提供劳务收到的现金", "G:SALES_SERVICES"),
    ("deposit_interbank_add", "客户存款和同业存放款项净增加额", "GI:DEPOSIT_INTERBANK_ADD"),
    ("loan_pbc_add", "向中央银行借款净增加额", "GB:LOAN_PBC_ADD"),
    ("ofi_bf_add", "向其他金融机构拆入资金净增加额", "G:OFI_BF_ADD"),
    ("receive_origic_premium", "收到原保险合同保费取得的现金", "GI:RECEIVE_ORIGIC_PREMIUM"),
    ("receive_reinsure_net", "收到再保险业务现金净额", "GI:RECEIVE_REINSURE_NET"),
    ("insured_invest_add", "保户储金及投资款净增加额", "GI:INSURED_INVEST_ADD"),
    ("disposal_tfa_add", "处置交易性金融资产净增加额", "GS:DISPOSAL_TFA_ADD"),
    (
        "receive_interest_commission",
        "收取利息、手续费及佣金的现金",
        "GBIS:RECEIVE_INTEREST_COMMISSION",
    ),
    ("borrow_fund_add", "拆入资金净增加额", "GBS:BORROW_FUND_ADD"),
    ("loan_advance_reduce", "发放贷款及垫款的净减少额", "G:LOAN_ADVANCE_REDUCE"),
    ("repo_business_add", "回购业务资金净增加额", "GS:REPO_BUSINESS_ADD"),
    ("receive_tax_refund", "收到的税收返还", "GIS:RECEIVE_TAX_REFUND"),
    ("receive_other_operate", "收到其他与经营活动有关的现金", "GBIS:RECEIVE_OTHER_OPERATE"),
    ("operate_inflow_other", "经营活动现金流入的其他项目", "GBIS:OPERATE_INFLOW_OTHER"),
    ("total_operate_inflow", "经营活动现金流入小计", "GBIS:TOTAL_OPERATE_INFLOW"),
    ("buy_services", "购买商品、接受劳务支付的现金", "G:BUY_SERVICES"),
    ("loan_advance_add", "客户贷款及垫款净增加额", "GBI:LOAN_ADVANCE_ADD"),
    ("pbc_interbank_add", "存放中央银行和同业款项净增加额", "GI:PBC_INTERBANK_ADD"),
    ("pay_origic_compensate", "支付原保险合同赔付等款项的现金", "GI:PAY_ORIGIC_COMPENSATE"),
    ("pay_interest_commission", "支付利息、手续费及佣金的现金", "GBIS:PAY_INTEREST_COMMISSION"),
    ("pay_policy_bonus", "支付保单红利的现金", "GI:PAY_POLICY_BONUS"),
    ("pay_staff_cash", "支付给职工以及为职工支付的现金", "GBIS:PAY_STAFF_CASH"),
    ("pay_all_tax", "支付的各项税费", "GBIS:PAY_ALL_TAX"),
    ("pay_other_operate", "支付其他与经营活动有关的现金", "GBIS:PAY_OTHER_OPERATE"),
    ("operate_outflow_other", "经营活动现金流出的其他项目", "GBIS:OPERATE_OUTFLOW_OTHER"),
    ("total_operate_outflow", "经营活动现金流出小计", "GBIS:TOTAL_OPERATE_OUTFLOW"),
    ("operate_netcash_other", "经营活动产生的现金流量净额其他项目", "GBIS:OPERATE_NETCASH_OTHER"),
    ("withdraw_invest", "收回投资收到的现金", "GBIS:WITHDRAW_INVEST"),
    ("receive_invest_income", "取得投资收益收到的现金", "GBIS:RECEIVE_INVEST_INCOME"),
    (
        "disposal_long_asset",
        "处置固定资产、无形资产和其他长期资产收回的现金净额",
        "GBIS:DISPOSAL_LONG_ASSET",
    ),
    (
        "disposal_subsidiary_other",
        "处置子公司及其他营业单位收到的现金",
        "GIS:DISPOSAL_SUBSIDIARY_OTHER",
    ),
    (
        "reduce_pledge_timedeposits",
        "减少质押和定期存款所收到的现金",
        "G:REDUCE_PLEDGE_TIMEDEPOSITS",
    ),
    ("receive_other_invest", "收到的其他与投资活动有关的现金", "GBIS:RECEIVE_OTHER_INVEST"),
    ("invest_inflow_other", "投资活动现金流入的其他项目", "GBIS:INVEST_INFLOW_OTHER"),
    ("total_invest_inflow", "投资活动现金流入小计", "GBIS:TOTAL_INVEST_INFLOW"),
    ("invest_pay_cash", "投资支付的现金", "GBIS:INVEST_PAY_CASH"),
    ("pledge_loan_add", "质押贷款净增加额", "G:PLEDGE_LOAN_ADD"),
    (
        "obtain_subsidiary_other",
        "取得子公司及其他营业单位支付的现金净额",
        "GBS:OBTAIN_SUBSIDIARY_OTHER",
    ),
    ("add_pledge_timedeposits", "增加质押和定期存款所支付的现金", "G:ADD_PLEDGE_TIMEDEPOSITS"),
    ("pay_other_invest", "支付其他与投资活动有关的现金", "GBIS:PAY_OTHER_INVEST"),
    ("invest_outflow_other", "投资活动现金流出的其他项目", "GBIS:INVEST_OUTFLOW_OTHER"),
    ("total_invest_outflow", "投资活动现金流出小计", "GBIS:TOTAL_INVEST_OUTFLOW"),
    ("invest_netcash_other", "投资活动产生的现金流量净额其他项目", "GBIS:INVEST_NETCASH_OTHER"),
    ("accept_invest_cash", "吸收投资收到的现金", "GBIS:ACCEPT_INVEST_CASH"),
    (
        "subsidiary_accept_invest",
        "子公司吸收少数股东投资收到的现金",
        "GBS:SUBSIDIARY_ACCEPT_INVEST",
    ),
    ("receive_loan_cash", "取得借款收到的现金", "GIS:RECEIVE_LOAN_CASH"),
    ("issue_bond", "发行债券收到的现金", "GBIS:ISSUE_BOND"),
    ("receive_other_finance", "收到的其他与筹资活动有关的现金", "GBIS:RECEIVE_OTHER_FINANCE"),
    ("finance_inflow_other", "筹资活动现金流入的其他项目", "GBIS:FINANCE_INFLOW_OTHER"),
    ("total_finance_inflow", "筹资活动现金流入小计", "GBIS:TOTAL_FINANCE_INFLOW"),
    ("pay_debt_cash", "偿还债务所支付的现金", "GBIS:PAY_DEBT_CASH"),
    ("assign_dividend_porfit", "分配股利、利润或偿付利息支付的现金", "GBIS:ASSIGN_DIVIDEND_PORFIT"),
    ("subsidiary_pay_dividend", "子公司支付给少数股东的股利、利润", "GS:SUBSIDIARY_PAY_DIVIDEND"),
    ("buy_subsidiary_equity", "购买子公司少数股权而支付的现金", "G:BUY_SUBSIDIARY_EQUITY"),
    ("pay_other_finance", "支付的其他与筹资活动有关的现金", "GBIS:PAY_OTHER_FINANCE"),
    ("subsidiary_reduce_cash", "子公司减资支付给少数股东的现金", "G:SUBSIDIARY_REDUCE_CASH"),
    ("finance_outflow_other", "筹资活动现金流出的其他项目", "GBIS:FINANCE_OUTFLOW_OTHER"),
    ("total_finance_outflow", "筹资活动现金流出小计", "GBIS:TOTAL_FINANCE_OUTFLOW"),
    ("finance_netcash_other", "筹资活动产生的现金流量净额其他项目", "GBIS:FINANCE_NETCASH_OTHER"),
    ("rate_change_effect", "汇率变动对现金及现金等价物的影响", "GBIS:RATE_CHANGE_EFFECT"),
    ("cce_add_other", "现金及现金等价物净增加额其他项目", "GBIS:CCE_ADD_OTHER"),
    ("cce_add", "现金及现金等价物净增加额", "GBIS:CCE_ADD"),
    ("begin_cce", "期初现金及现金等价物余额", "GBIS:BEGIN_CCE"),
    ("end_cce_other", "期末现金及现金等价物余额其他项目", "GBIS:END_CCE_OTHER"),
    ("netprofit", "净利润", "GBIS:NETPROFIT"),
    ("minority_interest", "少数股东损益", "G:MINORITY_INTEREST"),
    ("asset_impairment", "资产减值准备", "GBIS:ASSET_IMPAIRMENT"),
    ("fa_ir_depr", "固定资产和投资性房地产折旧", "GBIS:FA_IR_DEPR"),
    (
        "oilgas_biology_depr",
        "固定资产折旧、油气资产折耗、生产性生物资产折旧",
        "GS:OILGAS_BIOLOGY_DEPR",
    ),
    ("ir_depr", "投资性房地产折旧", "G:IR_DEPR"),
    ("ia_amortize", "无形资产摊销", "GBIS:IA_AMORTIZE"),
    ("lpe_amortize", "长期待摊费用摊销", "GBIS:LPE_AMORTIZE"),
    ("defer_income_amortize", "递延收益摊销", "G:DEFER_INCOME_AMORTIZE"),
    ("prepaid_expense_reduce", "待摊费用的减少", "G:PREPAID_EXPENSE_REDUCE"),
    ("accrued_expense_add", "预提费用的增加", "G:ACCRUED_EXPENSE_ADD"),
    (
        "disposal_longasset_loss",
        "处置固定资产、无形资产和其他长期资产的损失",
        "GBIS:DISPOSAL_LONGASSET_LOSS",
    ),
    ("fa_scrap_loss", "固定资产报废损失", "GBS:FA_SCRAP_LOSS"),
    ("fairvalue_change_loss", "公允价值变动损失", "GBIS:FAIRVALUE_CHANGE_LOSS"),
    ("finance_expense", "财务费用", "GS:FINANCE_EXPENSE"),
    ("invest_loss", "投资损失", "GBIS:INVEST_LOSS"),
    ("defer_tax", "递延所得税", "GBIS:DEFER_TAX"),
    ("dt_asset_reduce", "递延所得税资产减少", "GBIS:DT_ASSET_REDUCE"),
    ("dt_liab_add", "递延所得税负债增加", "GBIS:DT_LIAB_ADD"),
    ("predict_liab_add", "预计负债的增加", "G:PREDICT_LIAB_ADD"),
    ("inventory_reduce", "存货的减少", "GBS:INVENTORY_REDUCE"),
    ("operate_rece_reduce", "经营性应收项目的减少", "GBIS:OPERATE_RECE_REDUCE"),
    ("operate_payable_add", "经营性应付项目的增加", "GBIS:OPERATE_PAYABLE_ADD"),
    ("other", "其他", "GBIS:OTHER"),
    (
        "operate_netcash_othernote",
        "经营活动产生的现金流量净额其他项目",
        "G:OPERATE_NETCASH_OTHERNOTE",
    ),
    (
        "operate_netcash_balancenote",
        "经营活动产生的现金流量净额平衡项目",
        "G:OPERATE_NETCASH_BALANCENOTE",
    ),
    ("netcash_operatenote", "经营活动产生的现金流量净额", "G:NETCASH_OPERATENOTE"),
    ("debt_transfer_capital", "债务转为资本", "GBIS:DEBT_TRANSFER_CAPITAL"),
    ("convert_bond_1year", "一年内到期的可转换公司债券", "GBIS:CONVERT_BOND_1YEAR"),
    ("finlease_obtain_fa", "融资租入固定资产", "GBIS:FINLEASE_OBTAIN_FA"),
    (
        "uninvolve_investfin_other",
        "不涉及现金收支的投资和筹资活动金额其他项目",
        "GBIS:UNINVOLVE_INVESTFIN_OTHER",
    ),
    ("end_cash_excl_equivalents", "现金的期末余额", "GBIS:END_CASH"),
    ("begin_cash", "现金的期初余额", "GBIS:BEGIN_CASH"),
    ("end_cash_equivalents", "现金等价物的期末余额", "GBIS:END_CASH_EQUIVALENTS"),
    ("begin_cash_equivalents", "现金等价物的期初余额", "GBIS:BEGIN_CASH_EQUIVALENTS"),
    ("cce_add_othernote", "现金及现金等价物净增加额其他项目", "G:CCE_ADD_OTHERNOTE"),
    ("cce_add_balancenote", "现金及现金等价物净增加额平衡项目", "G:CCE_ADD_BALANCENOTE"),
    ("cce_addnote", "现金及现金等价物的净增加额", "G:CCE_ADDNOTE"),
    ("deposit_iofi_other", "客户存款和同业及其他金融机构存放款项净增加额", "B:DEPOSIT_IOFI_OTHER"),
    ("customer_deposit_add", "客户存款净增加额", "B:CUSTOMER_DEPOSIT_ADD"),
    ("iofi_add", "同业及其他金融机构存放款项净增加额", "B:IOFI_ADD"),
    ("pbc_iofi_reduce", "存放中央银行和同业款项及其他金融机构净减少额", "B:PBC_IOFI_REDUCE"),
    ("deposit_pbc_reduce", "存放中央银行款项净减少额", "B:DEPOSIT_PBC_REDUCE"),
    ("deposit_iofi_reduce", "存放同业及其他金融机构款项净减少额", "B:DEPOSIT_IOFI_REDUCE"),
    ("borrow_repo_add", "拆入资金及卖出回购金融资产款净增加额", "B:BORROW_REPO_ADD"),
    ("sell_repo_add", "卖出回购金融资产款净增加额", "B:SELL_REPO_ADD"),
    ("lend_resale_reduce", "拆出资金及买入返售金融资产净减少额", "B:LEND_RESALE_REDUCE"),
    ("lend_fund_reduce", "拆出资金净减少额", "B:LEND_FUND_REDUCE"),
    ("buy_resale_reduce", "买入返售金融资产净减少额", "B:BUY_RESALE_REDUCE"),
    ("net_cd", "存款证净额", "B:NET_CD"),
    ("trade_finliab_add", "交易性金融负债净增加额", "B:TRADE_FINLIAB_ADD"),
    ("trade_finasset_reduce", "交易性金融资产净减少额", "BIS:TRADE_FINASSET_REDUCE"),
    ("receive_interest", "收取利息的现金", "B:RECEIVE_INTEREST"),
    ("receive_commission", "收取手续费及佣金的现金", "B:RECEIVE_COMMISSION"),
    ("disposal_mortgage_asset", "处置抵债资产收到的现金", "B:DISPOSAL_MORTGAGE_ASSET"),
    ("withdraw_writeoff_loan", "收回的已于以前年度核销的贷款", "B:WITHDRAW_WRITEOFF_LOAN"),
    ("loan_pbc_reduce", "向中央银行借款净减少额", "B:LOAN_PBC_REDUCE"),
    ("pbc_iofi_add", "存放中央银行和同业及其他金融机构款项净增加额", "B:PBC_IOFI_ADD"),
    ("deposit_pbc_add", "存放中央银行款项净增加额", "B:DEPOSIT_PBC_ADD"),
    ("deposit_iofi_add", "存放同业及其他金融机构款项净增加额", "B:DEPOSIT_IOFI_ADD"),
    ("interbank_other_reduce", "同业及其他机构存放款减少净额", "B:INTERBANK_OTHER_REDUCE"),
    ("issued_cd_reduce", "已发行存款证净减少额", "B:ISSUED_CD_REDUCE"),
    ("lend_resale_add", "拆出资金及买入返售金融资产净增加额", "B:LEND_RESALE_ADD"),
    ("lend_fund_add", "拆出资金净增加额", "BS:LEND_FUND_ADD"),
    ("buy_resale_add", "买入返售金融资产净增加额", "B:BUY_RESALE_ADD"),
    ("borrow_repo_reduce", "拆入资金及卖出回购金融资产款净减少额", "B:BORROW_REPO_REDUCE"),
    ("borrow_fund_reduce", "拆入资金净减少额", "BS:BORROW_FUND_REDUCE"),
    ("sell_repo_reduce", "卖出回购金融资产净减少额", "B:SELL_REPO_REDUCE"),
    ("trade_finasset_add", "交易性金融资产净增加额", "B:TRADE_FINASSET_ADD"),
    ("trade_finliab_reduce", "交易性金融负债净减少额", "B:TRADE_FINLIAB_REDUCE"),
    ("pay_interest", "支付利息的现金", "B:PAY_INTEREST"),
    ("pay_commission", "支付手续费及佣金的现金", "B:PAY_COMMISSION"),
    ("buy_fin_lease", "购买融资租赁资产支付的现金", "B:BUY_FIN_LEASE"),
    ("accounts_rece_add", "应收账款净增加额", "B:ACCOUNTS_RECE_ADD"),
    ("receive_dividend_profit", "分得股利或利润所收到的现金", "B:RECEIVE_DIVIDEND_PROFIT"),
    (
        "disposal_subsidiary_joint",
        "处置子公司、联营企业及合营企业投资及其他企业收到的现金",
        "B:DISPOSAL_SUBSIDIARY_JOINT",
    ),
    ("issue_subbond", "发行次级债券所收到的现金", "B:ISSUE_SUBBOND"),
    ("issue_other_bond", "发行其他债券所收到的现金", "B:ISSUE_OTHER_BOND"),
    ("issue_cd", "发行存款证", "B:ISSUE_CD"),
    ("receive_add_equity", "增加股本所收到的现金", "B:RECEIVE_ADD_EQUITY"),
    ("pay_bond_interest", "偿付债券利息支付的现金", "B:PAY_BOND_INTEREST"),
    ("issue_shares_expense", "股份发行支付的费用", "B:ISSUE_SHARES_EXPENSE"),
    ("provision_invest_impairment", "计提投资减值准备", "B:PROVISION_INVEST_IMPAIRMENT"),
    ("transfer_invest_impairment", "转回投资减值准备", "B:TRANSFER_INVEST_IMPAIRMENT"),
    ("provision_loan_impairment", "计提贷款减值准备", "B:PROVISION_LOAN_IMPAIRMENT"),
    ("other_asset_impairment", "计提其他资产减值准备", "B:OTHER_ASSET_IMPAIRMENT"),
    ("provision_predict_liab", "计提预计负债", "BI:PROVISION_PREDICT_LIAB"),
    ("fixed_asset_depr", "固定资产折旧", "BI:FIXED_ASSET_DEPR"),
    ("ia_lpe_amortize", "无形资产及长期待摊费用等摊销", "BIS:IA_LPE_AMORTIZE"),
    ("longasset_amortize", "长期资产摊销", "BIS:LONGASSET_AMORTIZE"),
    ("receive_writeoff", "收到已核销款项", "B:RECEIVE_WRITEOFF"),
    ("exchange_loss", "汇兑损失", "BIS:EXCHANGE_LOSS"),
    ("bond_interest_expense", "发行债券利息支出", "B:BOND_INTEREST_EXPENSE"),
    ("loan_reduce", "贷款的减少", "B:LOAN_REDUCE"),
    ("deposit_add", "存款的增加", "B:DEPOSIT_ADD"),
    ("lend_add", "拆借款项的净增加", "B:LEND_ADD"),
    ("finasset_reduce", "金融性资产的减少", "B:FINASSET_REDUCE"),
    ("finliab_add", "金融性负债的增加", "B:FINLIAB_ADD"),
    ("fboperate_netcash_other", "经营活动产生的现金流量净额其他项目", "BS:FBOPERATE_NETCASH_OTHER"),
    ("fbnetcash_operate", "经营活动产生的现金流量净额", "BS:FBNETCASH_OPERATE"),
    ("fbcce_add_other", "现金及现金等价物净增加额其他项目", "BS:FBCCE_ADD_OTHER"),
    ("fbcce_add", "现金及现金等价物的净增加额", "BS:FBCCE_ADD"),
    ("receive_trade_finasset", "收到交易性金融资产现金净额", "I:RECEIVE_TRADE_FINASSET"),
    ("banksecurity_lend_add", "银行业务及证券业务拆借资金净增加额", "I:BANKSECURITY_LEND_ADD"),
    ("pbc_interbank_reduce", "存放中央银行和同业款项净减少额", "I:PBC_INTERBANK_REDUCE"),
    ("banksecurity_repo_add", "银行及证券业务卖出回购资金净增加额", "I:BANKSECURITY_REPO_ADD"),
    (
        "banksecurity_resale_reduce",
        "银行及证券业务买入返售资金净减少额",
        "I:BANKSECURITY_RESALE_REDUCE",
    ),
    ("pay_reinsure", "支付再保险业务现金净额", "I:PAY_REINSURE"),
    (
        "banksecurity_lend_reduce",
        "银行业务及证券业务拆借资金净减少额",
        "I:BANKSECURITY_LEND_REDUCE",
    ),
    (
        "banksecurity_resale_add",
        "银行业务及证券业务买入返售资金净增加额",
        "I:BANKSECURITY_RESALE_ADD",
    ),
    (
        "banksecurity_repo_reduce",
        "银行业务及证券业务卖出回购资金净减少额",
        "I:BANKSECURITY_REPO_REDUCE",
    ),
    ("insured_invest_reduce", "保户储金及投资款净减少额", "I:INSURED_INVEST_REDUCE"),
    ("pay_trade_finasset", "支付交易性金融资产现金净额", "I:PAY_TRADE_FINASSET"),
    ("receive_buy_resale", "收到买入返售金融资产现金净额", "IS:RECEIVE_BUY_RESALE"),
    ("insured_pla", "保户质押贷款净增加额", "I:INSURED_PLA"),
    (
        "purchase_subsidiary_other",
        "收购子公司及其他营业单位支付的现金净额",
        "I:PURCHASE_SUBSIDIARY_OTHER",
    ),
    (
        "disposal_subsidiary_outflow",
        "处置子公司及其他营业单位流出的现金净额",
        "I:DISPOSAL_SUBSIDIARY_OUTFLOW",
    ),
    ("pay_buy_resale", "支付买入返售金融资产现金净额", "IS:PAY_BUY_RESALE"),
    ("receive_sell_repo", "收到卖出回购金融资产款现金净额", "I:RECEIVE_SELL_REPO"),
    ("pay_sell_repo", "支付卖出回购金融资产款现金净额", "I:PAY_SELL_REPO"),
    ("extract_insurance_reserve", "提取的保险责任准备金", "I:EXTRACT_INSURANCE_RESERVE"),
    ("extract_unexpire_reserve", "提取的未到期的责任准备金", "I:EXTRACT_UNEXPIRE_RESERVE"),
    (
        "fb_operate_netcash_other",
        "经营活动产生的现金流量净额其他项目",
        "I:FB_OPERATE_NETCASH_OTHER",
    ),
    ("fb_netcash_operate", "经营活动产生的现金流量净额", "I:FB_NETCASH_OPERATE"),
    ("fb_cce_add_other", "现金及现金等价物净增加额其他项目", "I:FB_CCE_ADD_OTHER"),
    ("fb_cce_add", "现金及现金等价物的净增加额", "I:FB_CCE_ADD"),
    ("otherfintool_add", "购买、处置或发行其他金融工具净增加额", "S:OTHERFINTOOL_ADD"),
    ("underwrite_security", "承销证券收到的现金净额", "S:UNDERWRITE_SECURITY"),
    ("receive_agent_trade", "代理买卖证券收到的现金净额", "S:RECEIVE_AGENT_TRADE"),
    ("receive_agent_underwrite", "代理承销证券收到的现金净额", "S:RECEIVE_AGENT_UNDERWRITE"),
    ("trade_settle_add", "客户交易结算资金增加", "S:TRADE_SETTLE_ADD"),
    ("direct_invest_add", "直接投资经营资金增加", "S:DIRECT_INVEST_ADD"),
    ("disposal_tfa_reduce", "处置交易性金融资产的净减少额", "S:DISPOSAL_TFA_REDUCE"),
    ("otherfintool_reduce", "购买、处置或发行其他金融工具净减少额", "S:OTHERFINTOOL_REDUCE"),
    ("trade_settle_reduce", "客户交易结算资金减少", "S:TRADE_SETTLE_REDUCE"),
    ("direct_invest_reduce", "直接投资经营资金减少", "S:DIRECT_INVEST_REDUCE"),
    ("repo_business_reduce", "回购业务资金净减少额", "S:REPO_BUSINESS_REDUCE"),
    ("pay_agent_trade", "代理买卖证券支付的现金净额（净减少额）", "S:PAY_AGENT_TRADE"),
    ("disposal_afa_add", "处置可供出售金融资产净增加额", "S:DISPOSAL_AFA_ADD"),
    ("disposal_afa_reduce", "处置可供出售金融资产净减少额", "S:DISPOSAL_AFA_REDUCE"),
    ("afa_reduce", "可供出售金融资产的减少", "S:AFA_REDUCE"),
)

#: The LICO results-report fields of the items it carries, with their units.
_LICO = {
    ("income", "revenue"): ("TOTAL_OPERATE_INCOME", "yuan"),
    ("income", "net_profit"): ("PARENT_NETPROFIT", "yuan"),
}
_INDICATORS = (
    ("roe", "加权净资产收益率", "WEIGHTAVG_ROE", "percent"),
    ("eps", "基本每股收益", "BASIC_EPS", "yuan_per_share"),
    ("eps_deducted", "扣除非经常性损益后的基本每股收益", "DEDUCT_BASIC_EPS", "yuan_per_share"),
    ("bps", "每股净资产", "BPS", "yuan_per_share"),
    ("gross_margin", "销售毛利率", "XSMLL", "percent"),
    ("ocf_per_share", "每股经营现金流量", "MGJYXJJE", "yuan_per_share"),
    ("revenue_yoy", "营业总收入同比增长", "YSTZ", "percent"),
    ("net_profit_yoy", "归属净利润同比增长", "SJLTZ", "percent"),
)
_PER_SHARE = frozenset({("income", "basic_eps"), ("income", "diluted_eps")})


def _build() -> tuple[Item, ...]:
    items: list[Item] = []
    for statement_type, rows in (
        ("balance", _BALANCE),
        ("income", _INCOME),
        ("cashflow", _CASHFLOW),
    ):
        for code, name, spec in rows:
            key = (statement_type, code)
            lico = _LICO.get(key, (None, None))[0]
            unit = "yuan_per_share" if key in _PER_SHARE else "yuan"
            items.append(Item(statement_type, code, name, unit, _fields(spec), lico))
    for code, name, field, unit in _INDICATORS:
        items.append(Item("indicator", code, name, unit, MappingProxyType({}), field))
    return tuple(items)


ITEMS: tuple[Item, ...] = _build()
BY_KEY: Mapping[tuple[str, str], Item] = MappingProxyType({item.key: item for item in ITEMS})
if len(BY_KEY) != len(ITEMS):
    raise ImportError("financial_items: duplicate (statement_type, item_code)")

#: The 30 items the dataset held before the dictionary; their meaning never changes.
LEGACY_KEYS = frozenset(
    {
        *(
            ("income", code)
            for code in (
                "revenue",
                "operating_cost",
                "operating_profit",
                "total_profit",
                "net_profit",
                "net_profit_deducted",
                "income_tax",
                "sale_expense",
                "manage_expense",
                "finance_expense",
            )
        ),
        *(
            ("balance", code)
            for code in (
                "total_assets",
                "total_equity",
                "total_liabilities",
                "inventory",
                "accounts_receivable",
                "monetary_funds",
                "fixed_assets",
            )
        ),
        *(
            ("cashflow", code)
            for code in (
                "net_cash_operate",
                "net_cash_invest",
                "net_cash_finance",
                "capex",
                "end_cash",
            )
        ),
        *(("indicator", code) for code, *_ in _INDICATORS),
    }
)


def f10_report(family: str, statement_type: str) -> str:
    """The datacenter report holding *statement_type* for *family*."""
    if family not in FAMILIES:
        raise ValueError(f"unknown F10 family {family!r}")
    return f"RPT_F10_FINANCE_{family}{F10_REPORTS[statement_type]}"


def f10_fields(family: str, statement_type: str) -> Mapping[str, str]:
    """``{F10 field: item_code}`` for one family's *statement_type* report."""
    return MappingProxyType(
        {
            item.f10[family]: item.item_code
            for item in ITEMS
            if item.statement_type == statement_type and family in item.f10
        }
    )
