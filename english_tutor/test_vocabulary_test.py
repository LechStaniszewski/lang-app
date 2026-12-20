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

    def test_only_category_vocabulary_test_routes_are_exposed(self):
        routes = {route.path for route in main.app.routes}
        self.assertIn("/api/vocabulary-test/start", routes)
        self.assertNotIn("/api/vocab/check", routes)
        self.assertNotIn("/api/vocab/modules", routes)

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

    def test_admin_overview_keeps_language_stats_and_progress_per_user(self):
        created_at = main.iso_now()
        with main.get_db() as conn:
            conn.executemany(
                """
                INSERT INTO tutor_sessions (
                    user_id, learning_language, level, grammar_focus, pronunciation_focus,
                    drills_triggered, errors_logged, started_at, ended_at, duration_sec
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (1, "en", 4, 4, 5, 2, 1, created_at, created_at, 120),
                    (2, "en", 8, 8, 7, 5, 2, created_at, created_at, 300),
                ],
            )
            conn.executemany(
                """
                INSERT INTO error_logs (
                    user_id, original, correction, explanation, category,
                    learning_language, mastered, review_count, created_at
                ) VALUES (?, ?, ?, ?, 'grammar', 'en', ?, ?, ?)
                """,
                [
                    (1, "I has", "I have", "Use have", 1, 2, created_at),
                    (2, "They is", "They are", "Use are", 0, 1, created_at),
                ],
            )
            conn.executemany(
                """
                INSERT INTO vocab_progress (
                    user_id, module_key, word_id, learning_language,
                    mastery_score, verified_checks, updated_at
                ) VALUES (?, 'basics', ?, 'en', ?, ?, ?)
                """,
                [
                    (1, "word-one", 80, 2, created_at),
                    (2, "word-two", 20, 1, created_at),
                ],
            )
            conn.executemany(
                """
                INSERT INTO usage_events (user_id, feature, detail, created_at, learning_language)
                VALUES (?, ?, ?, ?, 'en')
                """,
                [
                    (1, "vocab_check", "score:80", created_at),
                    (1, "pronunciation_check", "passed:90", created_at),
                    (1, "error_review", "grammar:good", created_at),
                    (2, "vocab_check", "score:20", created_at),
                    (2, "pronunciation_check", "failed:70", created_at),
                    (2, "error_review", "grammar:retry", created_at),
                ],
            )

        overview = main._collect_admin_overview()
        aggregate = next(item for item in overview["learning_languages"] if item["code"] == "en")
        learner = next(
            item for item in overview["user_learning_languages"]
            if item["user_id"] == 1 and item["code"] == "en"
        )
        other = next(
            item for item in overview["user_learning_languages"]
            if item["user_id"] == 2 and item["code"] == "en"
        )
        self.assertEqual((aggregate["sessions"], aggregate["voice_minutes"]), (2, 7.0))
        self.assertEqual((learner["sessions"], learner["voice_minutes"], learner["avg_level"]), (1, 2.0, 4.0))
        self.assertEqual((other["sessions"], other["voice_minutes"], other["avg_level"]), (1, 5.0, 8.0))
        self.assertEqual(
            (learner["grammar_mastery_rate"], learner["vocab_avg_mastery"], learner["pronunciation_pass_rate"]),
            (100.0, 80.0, 100.0),
        )
        self.assertEqual(
            (other["grammar_mastery_rate"], other["vocab_avg_mastery"], other["pronunciation_pass_rate"]),
            (0.0, 20.0, 0.0),
        )

        today = main.now_utc().date().isoformat()
        learner_daily = next(
            item for item in overview["user_daily_language_progress"]
            if item["user_id"] == 1 and item["date"] == today and item["language"] == "en"
        )
        other_daily = next(
            item for item in overview["user_daily_language_progress"]
            if item["user_id"] == 2 and item["date"] == today and item["language"] == "en"
        )
        self.assertEqual(
            (learner_daily["vocabulary_score"], learner_daily["grammar_pass_rate"], learner_daily["pronunciation_score"]),
            (80.0, 100.0, 90.0),
        )
        self.assertEqual(learner_daily["speaking_minutes"], 2.0)
        self.assertEqual(
            (other_daily["vocabulary_score"], other_daily["grammar_pass_rate"], other_daily["pronunciation_score"]),
            (20.0, 0.0, 70.0),
        )
        self.assertEqual(other_daily["speaking_minutes"], 5.0)
        aggregate_daily = next(
            item for item in overview["daily_language_progress"]
            if item["date"] == today and item["language"] == "en"
        )
        self.assertEqual(aggregate_daily["speaking_minutes"], 7.0)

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
