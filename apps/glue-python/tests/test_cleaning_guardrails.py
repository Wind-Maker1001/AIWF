import unittest
from unittest.mock import patch

from aiwf.cleaning_spec_v2 import build_header_mapping
from aiwf.flows.cleaning_errors import CleaningGuardrailError
from aiwf.flows import cleaning


class CleaningGuardrailTests(unittest.TestCase):
    def test_prepare_cleaning_params_resolves_template_metadata_and_header_aliases(self):
        finance = cleaning._prepare_cleaning_params({"cleaning_template": "finance_report_v1"})
        self.assertEqual(finance["template_expected_profile"], "finance_statement")
        self.assertFalse(finance["blank_output_expected"])
        self.assertEqual(finance["rules"]["rename_map"]["Amt"], "amount")

        bank = cleaning._prepare_cleaning_params({"cleaning_template": "bank_statement_v1"})
        self.assertEqual(bank["rules"]["rename_map"]["Acct No"], "account_no")
        self.assertEqual(bank["rules"]["rename_map"]["Posting Dt"], "txn_date")
        self.assertEqual(bank["rules"]["rename_map"]["DR"], "debit_amount")

        customer = cleaning._prepare_cleaning_params({"cleaning_template": "customer_contact_v1"})
        self.assertEqual(customer["rules"]["rename_map"]["Cust Name"], "customer_name")
        self.assertEqual(customer["rules"]["rename_map"]["Mobile No"], "phone")

    def test_build_header_mapping_supports_bank_aliases(self):
        mapping = build_header_mapping(
            ["Acct No", "Posting Dt", "DR", "CR", "Balance"],
            canonical_profile="bank_statement",
            header_mapping_mode="auto",
        )
        fields = {item["raw_header"]: item["canonical_field"] for item in mapping}
        self.assertEqual(fields["Acct No"], "account_no")
        self.assertEqual(fields["Posting Dt"], "txn_date")
        self.assertEqual(fields["DR"], "debit_amount")
        self.assertEqual(fields["CR"], "credit_amount")
        self.assertEqual(fields["Balance"], "balance")

    def test_cleaning_blocks_high_confidence_template_profile_mismatch_before_execution(self):
        rows = [
            {
                "claim_text": "Tax policy is good and should be supported.",
                "speaker": "Alice",
                "source_url": "https://example.com/report",
            }
        ]
        with self.assertRaisesRegex(CleaningGuardrailError, "profile mismatch blocked"):
            cleaning._clean_rows(rows, {"cleaning_template": "finance_report_v1"})

    def test_cleaning_fails_closed_when_rust_semantics_are_unavailable(self):
        with patch.object(
            cleaning,
            "_try_rust_transform_rows_v3",
            return_value={"attempted": True, "ok": False, "error": "runtime unavailable"},
        ):
            with self.assertRaisesRegex(RuntimeError, "Rust executable semantics unavailable"):
                cleaning._clean_rows([{"id": 1, "amount": 10.0}], {})


if __name__ == "__main__":
    unittest.main()
