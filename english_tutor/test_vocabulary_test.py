import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import main


class VocabularyTestTests(unittest.TestCase):
    def setUp(self):
        self.original_db_path = main.DB_PATH
        self.temp_dir = tempfile.TemporaryDirectory()
        main.DB_PATH = Path(self.temp_dir.name) / "test.db"
        main.init_db()
        with main.get_db() as conn:
            conn.executemany(
                "INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)",
                [
                    ("learner", "unused", main.iso_now()),
                    ("other", "unused", main.iso_now()),
                ],
            )
        self.learner = {"id": 1, "username": "learner"}
        self.other = {"id": 2, "username": "other"}

    def tearDown(self):
        main.DB_PATH = self.original_db_path
        self.temp_dir.cleanup()

    def test_catalog_has_requested_hierarchy_and_word_count(self):
        self.assertEqual(len(main.VOCAB_TEST_CATALOG), 10)
        self.assertEqual(sum(len(category["subcategories"]) for category in main.VOCAB_TEST_CATALOG), 100)
        self.assertEqual(len(main.VOCAB_TEST_WORDS), 1000)
        self.assertEqual(len({word["term"].casefold() for word in main.VOCAB_TEST_WORDS}), 1000)
        self.assertIn("visitor", main._vocab_test_accepted_terms("gość"))
        self.assertIn("guest", main._vocab_test_accepted_terms("gość"))

    def test_category_test_records_private_score_and_elapsed_time(self):
        started = main.start_vocabulary_test(
            main.VocabularyTestStartPayload(category_key="daily_life"),
            self.learner,
        )
        self.assertEqual(len(started["questions"]), 10)
        self.assertEqual(len({question["subcategory"] for question in started["questions"]}), 10)

        with main.get_db() as conn:
            row = conn.execute(
                "SELECT questions_json FROM vocabulary_test_sessions WHERE id = ?",
                (started["session_id"],),
            ).fetchone()
        questions = json.loads(row["questions_json"])
        answers = {question["id"]: question["term"] for question in questions}

        with self.assertRaises(main.HTTPException) as error:
            main.finish_vocabulary_test(
                main.VocabularyTestFinishPayload(session_id=started["session_id"], answers=answers),
                self.other,
            )
        self.assertEqual(error.exception.status_code, 404)

        result = main.finish_vocabulary_test(
            main.VocabularyTestFinishPayload(session_id=started["session_id"], answers=answers),
            self.learner,
        )
        self.assertEqual((result["correct"], result["total"], result["level"]), (10, 10, 10))
        self.assertGreaterEqual(result["duration_sec"], 0)

        learner_catalog = main.get_vocabulary_test_catalog(self.learner)
        daily_progress = next(item for item in learner_catalog["progress"] if item["category_key"] == "daily_life")
        other_catalog = main.get_vocabulary_test_catalog(self.other)
        other_progress = next(item for item in other_catalog["progress"] if item["category_key"] == "daily_life")
        self.assertEqual((daily_progress["tests"], daily_progress["questions_answered"], daily_progress["accuracy"]), (1, 10, 100))
        self.assertEqual(other_progress["tests"], 0)

        admin_overview = main._collect_admin_overview()
        category_detail = next(
            item for item in admin_overview["vocabulary_test_user_categories"]
            if item["username"] == "learner" and item["category_key"] == "daily_life"
        )
        self.assertEqual(category_detail["level"], 10)
        self.assertEqual(category_detail["questions_answered"], 10)
        self.assertEqual(admin_overview["summary"]["total_vocabulary_tests"], 1)

    def test_incomplete_or_unknown_categories_are_rejected(self):
        with self.assertRaises(main.HTTPException) as unknown_category:
            main.start_vocabulary_test(
                main.VocabularyTestStartPayload(category_key="missing"),
                self.learner,
            )
        self.assertEqual(unknown_category.exception.status_code, 404)

        started = main.start_vocabulary_test(
            main.VocabularyTestStartPayload(category_key="food"),
            self.learner,
        )
        with self.assertRaises(main.HTTPException) as missing_answer:
            main.finish_vocabulary_test(
                main.VocabularyTestFinishPayload(
                    session_id=started["session_id"],
                    answers={"not-a-question": "answer"},
                ),
                self.learner,
            )
        self.assertEqual(missing_answer.exception.status_code, 422)

    def test_incorrect_answers_affect_level_and_completed_tests_cannot_be_replayed(self):
        started = main.start_vocabulary_test(
            main.VocabularyTestStartPayload(category_key="food"),
            self.learner,
        )
        with main.get_db() as conn:
            row = conn.execute(
                "SELECT questions_json FROM vocabulary_test_sessions WHERE id = ?",
                (started["session_id"],),
            ).fetchone()
        questions = json.loads(row["questions_json"])
        answers = {question["id"]: question["term"] for question in questions}
        answers[questions[0]["id"]] = "incorrect"

        payload = main.VocabularyTestFinishPayload(session_id=started["session_id"], answers=answers)
        result = main.finish_vocabulary_test(payload, self.learner)
        self.assertEqual((result["correct"], result["total"], result["level"]), (9, 10, 9))
        with self.assertRaises(main.HTTPException) as replay_error:
            main.finish_vocabulary_test(payload, self.learner)
        self.assertEqual(replay_error.exception.status_code, 404)


if __name__ == "__main__":
    unittest.main()
