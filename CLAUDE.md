# Apache Spark Lab

## Project goal

Apache Spark Lab is a self-study course that takes a beginner from no knowledge of Apache Spark to writing working PySpark batch and streaming jobs. The audience is Vietnamese-speaking learners, so all learner-facing content is written in Vietnamese.

The project has two parts that are used together:

1. **Website (`site/`)**: lesson modules with explanations, interactive visual examples, an auto-graded quiz per module, the exercise list per module, the capstone projects, a setup guide and a glossary.
2. **Hands-on labs (`labs/`)**: PySpark exercises for every module and capstone projects, each with automated tests and a reference solution, run locally in Spark local mode.

### Objectives

- Cover the core of Spark in a logical order: concepts and architecture, RDDs, shuffles, DataFrames, Spark SQL and window functions, joins, data sources, performance tuning and Structured Streaming.
- Explain each core mechanism (partitions, lazy evaluation, shuffles, joins, data skew, event-time windows) with an interactive visualization that the learner can control step by step.
- Give every module a quiz checked in the browser and exercises checked by `pytest`, so the learner gets immediate feedback.
- Provide capstone projects that combine several modules on realistic data: batch ETL, log analytics and stream processing.
- Run fully offline: the website opens directly from `site/index.html` with no build step, server or CDN; the labs need only Python, Java and the packages in `labs/requirements.txt`.

### Non-goals

- No backend, user accounts or remote storage. Learning progress is kept in the browser's `localStorage`.
- No cluster deployment. All labs run in Spark local mode.
- No coverage of Scala/Java APIs, MLlib or GraphX beyond pointers for further study.

## Repository layout

```
site/                       Static website (vanilla HTML/CSS/JS)
  index.html                Single entry point, hash-based routing (#/module/m03, ...)
  css/style.css
  js/core.js                Registry, router, progress storage, rendering, code highlighting
  js/visuals/*.js           Interactive visualizations, registered by name
  js/content/*.js           Module, project and glossary content (data only)
labs/                       PySpark exercises
  requirements.txt
  conftest.py               Shared SparkSession fixture and the --solutions option
  exercises/mXX_*.py        Learner files: functions marked TODO
  solutions/mXX_*.py        Reference solutions with the same function signatures
  tests/test_mXX_*.py       Tests; run against exercises/ by default, solutions/ with --solutions
  projects/pN_*/            Capstone projects: starter, solution and tests
  data/                     Sample datasets and the generator script
```

## Conventions

- **Language**: learner-facing text (site content, README, exercise docstrings and comments) is Vietnamese. Code identifiers, file names and this file are English.
- **Site**: no frameworks, no build step and no external resources; scripts are classic `<script>` tags (not ES modules) so the page works from `file://`. Content files only call `SparkLab.registerModule`, `SparkLab.registerProject` or `SparkLab.registerGlossary`; visual files only call `SparkLab.registerVisual`. Lesson HTML embeds a visualization with `<div data-visual="name"></div>` and code with `<pre data-lang="python">`.
- **Labs**: each exercise is a function with a docstring stating the expected input and output. Tests build their own small inline data so results are exact and fast; the datasets in `labs/data/` are for the `main()` runs and for exploration.
- **Every exercise has a test and a reference solution.** `pytest --solutions` must pass before a change is complete.
- **Compatibility**: code targets PySpark 3.5 and 4.x with Java 17.

## Commands

```bash
# Website: open directly in a browser
xdg-open site/index.html

# Labs setup (run from labs/)
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

# Run the tests of one module against the learner's code
pytest tests/test_m03_rdd.py

# Verify all reference solutions
pytest --solutions

# Regenerate the sample datasets (deterministic)
python data/generate_data.py
```

## Adding a module

1. Add `site/js/content/mXX.js` (lesson sections, quiz, exercise list) and include it in `site/index.html`.
2. Add a visualization in `site/js/visuals/` if the module introduces a new mechanism.
3. Add `labs/exercises/mXX_name.py`, `labs/solutions/mXX_name.py` and `labs/tests/test_mXX_name.py`.
4. Run `pytest --solutions` and open the module page to check the quiz and the visualization.
