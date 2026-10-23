import docx
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_ALIGN_VERTICAL
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
import os

def set_cell_background(cell, fill_hex):
    tcPr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement('w:shd')
    shd.set(qn('w:val'), 'clear')
    shd.set(qn('w:color'), 'auto')
    shd.set(qn('w:fill'), fill_hex)
    tcPr.append(shd)

def set_cell_margins(cell, top=100, bottom=100, left=150, right=150):
    tcPr = cell._tc.get_or_add_tcPr()
    tcMar = OxmlElement('w:tcMar')
    for m, val in [('top', top), ('bottom', bottom), ('left', left), ('right', right)]:
        node = OxmlElement(f'w:{m}')
        node.set(qn('w:w'), str(val))
        node.set(qn('w:type'), 'dxa')
        tcMar.append(node)
    tcPr.append(tcMar)

def add_horizontal_rule(doc, color_hex="1E3A8A"):
    p = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(4)
    p.paragraph_format.space_after = Pt(12)
    pBdr = OxmlElement('w:pBdr')
    bottom = OxmlElement('w:bottom')
    bottom.set(qn('w:val'), 'single')
    bottom.set(qn('w:sz'), '12')  # 1.5 pt
    bottom.set(qn('w:space'), '1')
    bottom.set(qn('w:color'), color_hex)
    pBdr.append(bottom)
    p._p.get_or_add_pPr().append(pBdr)

def build_abstract_docx(output_path):
    doc = docx.Document()
    
    # Page setup - 1 inch margins
    sections = doc.sections
    for section in sections:
        section.top_margin = Inches(1.0)
        section.bottom_margin = Inches(1.0)
        section.left_margin = Inches(1.0)
        section.right_margin = Inches(1.0)
        
    # Styles
    PRIMARY_COLOR = RGBColor(30, 58, 138)    # Deep Navy Blue (#1E3A8A)
    SECONDARY_COLOR = RGBColor(71, 85, 105)  # Slate Gray (#475569)
    TEXT_COLOR = RGBColor(15, 23, 42)        # Charcoal / Slate-900 (#0F172A)
    MUTED_COLOR = RGBColor(100, 116, 139)    # Muted Slate (#64748B)
    
    # Base Normal Style
    normal_style = doc.styles['Normal']
    normal_style.font.name = 'Calibri'
    normal_style.font.size = Pt(11)
    normal_style.font.color.rgb = TEXT_COLOR
    
    # Title
    p_title = doc.add_paragraph()
    p_title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_title.paragraph_format.space_before = Pt(0)
    p_title.paragraph_format.space_after = Pt(2)
    run_topic_label = p_title.add_run("Topic : ")
    run_topic_label.font.size = Pt(13)
    run_topic_label.font.bold = True
    run_topic_label.font.color.rgb = SECONDARY_COLOR
    
    run_title = p_title.add_run("GridSense - Real time Energy Monitoring System")
    run_title.font.size = Pt(17)
    run_title.font.bold = True
    run_title.font.color.rgb = PRIMARY_COLOR
    
    # Subtitle / Department tag
    p_sub = doc.add_paragraph()
    p_sub.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_sub.paragraph_format.space_before = Pt(2)
    p_sub.paragraph_format.space_after = Pt(10)
    run_sub = p_sub.add_run("Big Data Engineering, Real-Time Streaming & Predictive Lakehouse Platform")
    run_sub.font.size = Pt(10.5)
    run_sub.font.italic = True
    run_sub.font.color.rgb = MUTED_COLOR

    # Team Members Block
    p_team_heading = doc.add_paragraph()
    p_team_heading.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_team_heading.paragraph_format.space_before = Pt(4)
    p_team_heading.paragraph_format.space_after = Pt(2)
    run_team_head = p_team_heading.add_run("Project Team")
    run_team_head.font.size = Pt(11)
    run_team_head.font.bold = True
    run_team_head.font.color.rgb = SECONDARY_COLOR

    p_team = doc.add_paragraph()
    p_team.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_team.paragraph_format.space_before = Pt(0)
    p_team.paragraph_format.space_after = Pt(10)
    
    run_m1 = p_team.add_run("Varunesh S (24PW28)")
    run_m1.font.size = Pt(11.5)
    run_m1.font.bold = True
    run_m1.font.color.rgb = TEXT_COLOR
    
    p_team.add_run("   |   ")
    
    run_m2 = p_team.add_run("Rajeev G (24PW26)")
    run_m2.font.size = Pt(11.5)
    run_m2.font.bold = True
    run_m2.font.color.rgb = TEXT_COLOR

    # Decorative Divider Line
    add_horizontal_rule(doc, color_hex="1E3A8A")

    # Abstract Section
    p_abs_h = doc.add_paragraph()
    p_abs_h.paragraph_format.space_before = Pt(6)
    p_abs_h.paragraph_format.space_after = Pt(6)
    run_abs_h = p_abs_h.add_run("Project Abstract")
    run_abs_h.font.size = Pt(14)
    run_abs_h.font.bold = True
    run_abs_h.font.color.rgb = PRIMARY_COLOR
    
    # Abstract Text Paragraph 1
    p_abs1 = doc.add_paragraph()
    p_abs1.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
    p_abs1.paragraph_format.space_before = Pt(0)
    p_abs1.paragraph_format.space_after = Pt(8)
    p_abs1.paragraph_format.line_spacing = 1.15
    p_abs1.add_run(
        "GridSense is an enterprise-scale big data engineering, real-time streaming, and predictive analytics "
        "platform designed to monitor, forecast, and detect anomalies in commercial energy consumption across distributed power grids. "
        "Leveraging high-resolution multivariate telemetry from the Building Data Genome 2 (BDG2) dataset—spanning 158 commercial and "
        "institutional facilities across 17 global sites and exceeding 5.69 million timestamped observations—the platform operates as an "
        "intelligent grid control tower. By establishing a dual-path architecture comprising an analytical lakehouse and an asynchronous "
        "streaming engine, GridSense bridges the gap between high-throughput operational monitoring and deep historical intelligence."
    )

    # Abstract Text Paragraph 2
    p_abs2 = doc.add_paragraph()
    p_abs2.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
    p_abs2.paragraph_format.space_before = Pt(0)
    p_abs2.paragraph_format.space_after = Pt(14)
    p_abs2.paragraph_format.line_spacing = 1.15
    p_abs2.add_run(
        "In the real-time path, smart meter telemetry is buffered through Apache Kafka and processed via PySpark Structured Streaming with a "
        "2-hour watermark and stateful deduplication. Live events are evaluated using a dynamic stream-static z-score anomaly detection engine "
        "and 6-hour sliding window aggregations, routing verified metrics and immediate spike alerts to Apache HBase with sub-millisecond write "
        "latencies and reverse-timestamp row keys. Simultaneously, the analytical path maintains an optimized, Snappy-compressed Parquet lakehouse, "
        "interrogated via DuckDB for instantaneous in-process analytical queries and PySpark SQL for comprehensive multi-meter diagnostics "
        "(including energy use intensity, diurnal demand curves, and weather correlations). Complementing telemetry monitoring, PySpark MLlib "
        "distributed regression models deliver reliable 1-hour and 24-hour ahead demand forecasts. An interactive Streamlit mission control dashboard "
        "unifies live anomaly alerts, site telemetry, and executive lakehouse analytics into a centralized operational cockpit."
    )

    # Tech Stack Section
    p_tech_h = doc.add_paragraph()
    p_tech_h.paragraph_format.space_before = Pt(10)
    p_tech_h.paragraph_format.space_after = Pt(6)
    run_tech_h = p_tech_h.add_run("Technologies Used & One-Line Descriptions")
    run_tech_h.font.size = Pt(14)
    run_tech_h.font.bold = True
    run_tech_h.font.color.rgb = PRIMARY_COLOR

    tech_stacks = [
        ("Apache Kafka", "High-throughput distributed message broker that ingests, buffers, and decouples real-time smart meter telemetry streams."),
        ("Apache Spark Core (RDD)", "Distributed compute engine executing low-level resilient distributed dataset transformations for parallel data processing."),
        ("Apache Spark SQL", "Catalyst-optimized structured query engine for scalable historical analytics, data quality screening, and lakehouse auditing."),
        ("Apache Spark Structured Streaming", "Micro-batch stream processing engine providing watermarked deduplication, sliding window aggregations, and real-time anomaly detection."),
        ("Apache Spark MLlib", "Distributed machine learning library used to build and train scalable regression models for short-term and day-ahead electricity demand forecasting."),
        ("Apache HBase", "Distributed wide-column NoSQL database engineered for sub-millisecond writes, real-time alert persistence, and fast reverse-timestamp range scans."),
        ("Apache Parquet", "Columnar storage format offering high-ratio Snappy compression, partition pruning, and zero-redundancy historical lakehouse storage."),
        ("DuckDB", "In-process analytical OLAP SQL engine delivering ultra-fast, zero-copy analytical queries and feature aggregation directly over Parquet files."),
        ("Streamlit", "Python-based web framework providing an interactive, real-time mission control operations dashboard for grid analytics and alert triage."),
        ("Docker & Docker Compose", "Container orchestration system enabling isolated, reproducible, and reliable deployment of distributed Kafka and HBase services."),
        ("Python", "Primary programming language orchestrating distributed pipelines, batch ETL workflows, statistical algorithms, and system integrations.")
    ]

    # Create a clean, elegant table for Tech Stacks
    table = doc.add_table(rows=1, cols=2)
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False

    # Set column widths
    table.columns[0].width = Inches(2.2)
    table.columns[1].width = Inches(4.3)

    # Header Row
    hdr_cells = table.rows[0].cells
    hdr_cells[0].width = Inches(2.2)
    hdr_cells[1].width = Inches(4.3)
    
    hdr_cells[0].text = "Technology"
    hdr_cells[1].text = "Role & Description"

    for i in range(2):
        set_cell_background(hdr_cells[i], "1E3A8A")  # Deep Navy
        set_cell_margins(hdr_cells[i], top=120, bottom=120, left=150, right=150)
        p = hdr_cells[i].paragraphs[0]
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT
        for run in p.runs:
            run.font.bold = True
            run.font.size = Pt(10.5)
            run.font.color.rgb = RGBColor(255, 255, 255)

    # Populate Data Rows
    for idx, (tech, desc) in enumerate(tech_stacks):
        row_cells = table.add_row().cells
        row_cells[0].width = Inches(2.2)
        row_cells[1].width = Inches(4.3)
        
        # Alternating row background for readability
        bg_color = "F8FAFC" if idx % 2 == 0 else "FFFFFF"
        for c in row_cells:
            set_cell_background(c, bg_color)
            set_cell_margins(c, top=80, bottom=80, left=150, right=150)

        # Tech cell
        p_tech = row_cells[0].paragraphs[0]
        p_tech.paragraph_format.space_before = Pt(0)
        p_tech.paragraph_format.space_after = Pt(0)
        run_t = p_tech.add_run(tech)
        run_t.font.bold = True
        run_t.font.size = Pt(10)
        run_t.font.color.rgb = PRIMARY_COLOR

        # Description cell
        p_desc = row_cells[1].paragraphs[0]
        p_desc.paragraph_format.space_before = Pt(0)
        p_desc.paragraph_format.space_after = Pt(0)
        run_d = p_desc.add_run(desc)
        run_d.font.size = Pt(9.5)
        run_d.font.color.rgb = TEXT_COLOR

    # Add light borders to table in XML
    tblPr = table._tbl.tblPr
    tblBorders = OxmlElement('w:tblBorders')
    for border_name in ['top', 'left', 'bottom', 'right', 'insideH']:
        border = OxmlElement(f'w:{border_name}')
        border.set(qn('w:val'), 'single')
        border.set(qn('w:sz'), '4')  # 0.5 pt
        border.set(qn('w:space'), '0')
        border.set(qn('w:color'), 'CBD5E1')  # Light Slate Gray (#CBD5E1)
        tblBorders.append(border)
    insideV = OxmlElement('w:insideV')
    insideV.set(qn('w:val'), 'none')
    tblBorders.append(insideV)
    tblPr.append(tblBorders)

    # Save document
    doc.save(output_path)
    print(f"Successfully generated DOCX at: {output_path}")

if __name__ == "__main__":
    out_file = r"d:\GridSense\GridSense_Project_Abstract.docx"
    build_abstract_docx(out_file)
