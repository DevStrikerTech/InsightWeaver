# InsightWeaver

A Dagster-based POC for generative business storytelling from your data.  
Uses Google Gemini for LLM & embeddings, Pinecone for vector search, LangGraph for stateful pipelines, and Dagstermill
for notebook reports.

---

## Features

- **raw_product_data**: fetches product catalog from FakeStore API
- **raw_sales_data**: ingests sales records from FakeStore API
- **monthly_revenue**: aggregates sales into monthly totals
- **revenue_story**: generates a narrative summary via Gemini
- **story_agent**: RAG + agentic Q&A over revenue data (embeddings → Pinecone → LangGraph)
- **revenue_report**: executes a Jupyter notebook with plots + agent’s narrative

---

## Installation & Setup

```bash
git clone https://github.com/your_org/insightweaver.git
cd insightweaver

python3.11.8 -m venv .venv
# Linux/macOS:
source .venv/bin/activate
# Windows:
.venv\Scripts\activate

pip install -e .
pip install dagstermill
```

## Configuration

```bash
GEMINI_API_KEY=

PINECONE_API_KEY=
PINECONE_INDEX=
PINECONE_DIMENSION=
PINECONE_METRIC=
PINECONE_CLOUD=
PINECONE_REGION=

FAKE_STORE_BASE_URL=
```

## Usage

```bash
dagster dev

Open http://localhost:3000
```

## Project Structure

```bash
.
├── README.md
├── pyproject.toml
├── setup.cfg
├── workspace.yaml
├── .env                       
├── configs/
│   └── development.yaml       
├── src/
│   └── insightweaver/
│       ├── repository.py      
│       ├── assets/
│       │   ├── raw_product_data.py
│       │   ├── raw_sales_data.py
│       │   ├── monthly_revenue.py
│       │   ├── revenue_story.py
│       │   ├── story_agent.py
│       │   └── revenue_report.py
│       ├── resources/
│       │   ├── pinecone_resource.py
│       │   └── gemini_resource.py
│       └── schemas/
│           └── data_schemas.py
├── notebooks/
│   └── rev_report.ipynb   
└── tests/                     
```