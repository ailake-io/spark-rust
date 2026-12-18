//! Notebook tasks: a notebook becomes a Python script run like a
//! `spark_python_task` against Spark Connect.
//!
//! Formats: Jupyter (`.ipynb`) and Databricks source files (`.py` with
//! `# Databricks notebook source` / `# COMMAND ----------`, `.sql` with
//! `-- COMMAND ----------`). `%sql` cells run through `spark.sql`, `%md`
//! cells are skipped, `%python` is dropped; other magics (`%sh`, `%pip`,
//! `%run`, `%scala`, `%r`) fail the task instead of being silently skipped.
//! The script gets `spark`, `display`, `dbutils.widgets.get` (from
//! `base_parameters` and job parameters) and `dbutils.notebook.exit`.

use std::collections::BTreeMap;

enum Cell {
    Python(String),
    Sql(String),
}

/// The notebook at `path` (with `text`) as a runnable Python script.
pub fn to_script(
    path: &str,
    text: &str,
    parameters: &BTreeMap<String, String>,
) -> Result<String, String> {
    let cells = if path.ends_with(".ipynb") {
        jupyter_cells(text)?
    } else if path.ends_with(".sql") {
        source_cells(text, "--", true)?
    } else {
        source_cells(text, "#", false)?
    };
    let mut script = prelude(parameters);
    for (index, cell) in cells.into_iter().enumerate() {
        script.push_str(&format!("\n# --- cell {}\n", index + 1));
        match cell {
            Cell::Python(code) => script.push_str(&code),
            Cell::Sql(sql) => {
                for statement in crate::pipelines::split_statements(&sql) {
                    script.push_str(&format!("_last = spark.sql({})\n", py_string(&statement)));
                }
                script.push_str("display(_last)\n");
            }
        }
        script.push('\n');
    }
    script.push_str("\n_finish(0)\n");
    Ok(script)
}

fn prelude(parameters: &BTreeMap<String, String>) -> String {
    let params = serde_json::to_string(parameters).unwrap_or_else(|_| "{}".into());
    format!(
        r#"import json as _json, os as _os, sys as _sys, traceback as _traceback
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
_params = _json.loads({params})
_last = None

def display(obj, *args, **kwargs):
    if hasattr(obj, "show"):
        obj.show(20, truncate=False)
    elif obj is not None:
        print(obj)

def _finish(code):
    # Leave without interpreter shutdown: finalizing the gRPC channel there
    # can hang forever.
    _sys.stdout.flush()
    _sys.stderr.flush()
    _os._exit(code)

class _Widgets:
    def get(self, name):
        if name not in _params:
            raise ValueError("No input widget named " + name + " is defined")
        return _params[name]
    def text(self, name, default="", label=None):
        _params.setdefault(name, default)
    dropdown = combobox = lambda self, name, default="", choices=None, label=None: self.text(name, default)
    def getAll(self):
        return dict(_params)

class _Notebook:
    def exit(self, value=""):
        print("notebook exit:", value)
        _finish(0)

class _DbUtils:
    widgets = _Widgets()
    notebook = _Notebook()

dbutils = _DbUtils()

def _excepthook(kind, value, traceback):
    _traceback.print_exception(kind, value, traceback)
    _finish(1)

_sys.excepthook = _excepthook
"#,
        params = py_string(&params)
    )
}

/// A Python string literal (JSON escaping is valid Python).
fn py_string(text: &str) -> String {
    serde_json::to_string(text).expect("string serializes")
}

fn jupyter_cells(text: &str) -> Result<Vec<Cell>, String> {
    let notebook: serde_json::Value =
        serde_json::from_str(text).map_err(|e| format!("invalid .ipynb: {e}"))?;
    let cells = notebook["cells"]
        .as_array()
        .ok_or("invalid .ipynb: no cells")?;
    let mut out = Vec::new();
    for cell in cells {
        if cell["cell_type"] != "code" {
            continue;
        }
        let source = match &cell["source"] {
            serde_json::Value::Array(lines) => {
                lines.iter().filter_map(|l| l.as_str()).collect::<String>()
            }
            serde_json::Value::String(s) => s.clone(),
            _ => continue,
        };
        out.extend(magic_cell(&source)?);
    }
    Ok(out)
}

/// A cell's code, honoring a leading `%sql`/`%python`/`%md` magic.
fn magic_cell(source: &str) -> Result<Option<Cell>, String> {
    let trimmed = source.trim_start();
    let (first, rest) = trimmed.split_once('\n').unwrap_or((trimmed, ""));
    let magic = first.trim();
    Ok(match magic {
        "%sql" => Some(Cell::Sql(rest.to_string())),
        "%python" => Some(Cell::Python(rest.to_string())),
        "%md" | "%md-sandbox" => None,
        m if m.starts_with('%') || m.starts_with('!') => {
            return Err(format!(
                "notebook magic {m} is not supported (only %sql, %python, %md)"
            ));
        }
        _ if trimmed.is_empty() => None,
        _ => Some(Cell::Python(source.to_string())),
    })
}

/// Databricks source format: cells split by `<comment> COMMAND ----------`,
/// magic lines prefixed by `<comment> MAGIC `.
fn source_cells(text: &str, comment: &str, sql_default: bool) -> Result<Vec<Cell>, String> {
    let separator = format!("{comment} COMMAND ----------");
    let header = format!("{comment} Databricks notebook source");
    let magic_prefix = format!("{comment} MAGIC");
    let mut out = Vec::new();
    for raw in text.split(&separator) {
        let lines: Vec<&str> = raw.lines().filter(|line| line.trim() != header).collect();
        if lines.iter().all(|l| l.trim().is_empty()) {
            continue;
        }
        let is_magic = lines
            .iter()
            .filter(|l| !l.trim().is_empty())
            .all(|l| l.trim_start().starts_with(&magic_prefix));
        if is_magic {
            let code: String = lines
                .iter()
                .map(|l| {
                    let rest = l.trim_start().strip_prefix(&magic_prefix).unwrap_or("");
                    format!("{}\n", rest.strip_prefix(' ').unwrap_or(rest))
                })
                .collect();
            out.extend(magic_cell(&code)?);
        } else {
            let code = lines.join("\n");
            out.push(if sql_default {
                Cell::Sql(code)
            } else {
                Cell::Python(code)
            });
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn databricks_source_and_jupyter_become_scripts() {
        let source = "# Databricks notebook source\nx = dbutils.widgets.get('n')\n\n# COMMAND ----------\n\n# MAGIC %sql\n# MAGIC SELECT 1;\n# MAGIC SELECT 2\n\n# COMMAND ----------\n\n# MAGIC %md\n# MAGIC # Title\n";
        let params = BTreeMap::from([("n".to_string(), "5".to_string())]);
        let script = to_script("/n.py", source, &params).unwrap();
        assert!(script.contains("x = dbutils.widgets.get('n')"));
        assert!(script.contains("spark.sql(\"SELECT 1\")"));
        assert!(script.contains("spark.sql(\"SELECT 2\")"));
        assert!(!script.contains("Title"));
        assert!(script.contains(r#"{\"n\":\"5\"}"#));

        let ipynb = r##"{"cells":[{"cell_type":"markdown","source":["# t"]},{"cell_type":"code","source":["%sql\n","SELECT 3"]},{"cell_type":"code","source":"print(1)"}]}"##;
        let script = to_script("/n.ipynb", ipynb, &BTreeMap::new()).unwrap();
        assert!(script.contains("spark.sql(\"SELECT 3\")") && script.contains("print(1)"));

        let sql = "-- Databricks notebook source\nSELECT 4\n-- COMMAND ----------\nSELECT 5";
        assert!(
            to_script("/n.sql", sql, &BTreeMap::new())
                .unwrap()
                .contains("spark.sql(\"SELECT 5\")")
        );

        let shell = r#"{"cells":[{"cell_type":"code","source":"%sh ls"}]}"#;
        assert!(
            to_script("/n.ipynb", shell, &BTreeMap::new())
                .unwrap_err()
                .contains("%sh")
        );
    }
}
