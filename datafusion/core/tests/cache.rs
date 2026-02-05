use std::{collections::HashMap, sync::Arc};

use arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field};
use datafusion::prelude::{CsvReadOptions, SessionConfig, SessionContext};
use datafusion_common::ScalarValue;
use datafusion_execution::TaskContext;
use datafusion_physical_plan::{collect, display::DisplayableExecutionPlan, execution_plan::ExecuteCacheContext};



#[tokio::test]
async fn test1() -> datafusion::common::Result<()> {
    // register the table
    let ctx = SessionContext::new();
    ctx.register_csv("example", "/Users/macbookair/vscode/my_datafusion/tests/data/example.csv", CsvReadOptions::new()).await?;

    // create a plan to run a SQL query
    let ligical_plan = ctx.sql("SELECT a, MIN(b),now() FROM example WHERE a <= b GROUP BY a LIMIT 100").await?.into_optimized_plan()?;

    println!("{}", ligical_plan.display_indent());

    // 生成物理计划
    let execution_plan = ctx.sql("SELECT a, MIN(b),now() FROM example WHERE a <= b GROUP BY a LIMIT 100").await?.create_physical_plan().await?;

    let res = ctx.sql("SELECT a, MIN(b) FROM example WHERE a <= b GROUP BY a LIMIT 100").await?.collect().await?;

    println!("{}", DisplayableExecutionPlan::new(execution_plan.as_ref()).indent(true));


    res.iter().for_each(|batch| {
        println!("{:?}", batch);
    });

    Ok(())
}

#[tokio::test]
async fn test_time_function() -> datafusion::common::Result<()> {
    let ctx = SessionContext::new();
    let sql = "select now(), current_date(), current_time()";
    let df = ctx.sql(sql).await?;
    let ligical_plan = df.logical_plan();
    println!("{}", ligical_plan.display_indent());

    let ligical_plan = ctx.sql(sql).await?.into_optimized_plan()?;
    println!("{}", ligical_plan.display_indent());

    let execution_plan = ctx.sql(sql).await?.create_physical_plan().await?;
    println!("{}", DisplayableExecutionPlan::new(execution_plan.as_ref()).indent(true));

    let res = ctx.sql(sql).await?.collect().await?;

    res.iter().for_each(|batch| {
        println!("{:?}", batch);
    });

    Ok(())
}


#[tokio::test]
async fn test2() -> datafusion::common::Result<()> {
    let ctx = SessionContext::new();
    //let sql = "select count(opponent), sum(amount),now() from t where amount > 1.0 group by opponent";

    let sql = "select count(opponent), sum(amount),(select ss from a) as ss from t where amount > 1.0 group by opponent";

    // 方法1: 解析为 Statement
    let statement = ctx.state().sql_to_statement(sql, "Generic")?;

    // 方法2: 直接获取表引用
    let table_refs = ctx.state().resolve_table_references(&statement)?;
    println!("表名: {:?}", table_refs);
    Ok(())
}


#[tokio::test]
async fn test_sql_limit() -> datafusion::common::Result<()> {
    let config = SessionConfig::new().set_bool("datafusion.execution.enable_cache", true);

    // The SessionContext is the main high level API for interacting with DataFusion
    let ctx = SessionContext::new_with_config(config);
    //let ctx = SessionContext::new();

    // 表结构
    let mut builder = arrow::datatypes::SchemaBuilder::with_capacity(3_usize);
    builder.push(Field::new("biz_time", DataType::Int64, true));
    builder.push(Field::new("amount", DataType::Float64, true));
    builder.push(Field::new("opponent", DataType::Utf8, true));

    let data = RecordBatch::try_from_iter(vec![
        ("biz_time", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        ("amount", Arc::new(Float64Array::from(vec![9000.0, 8000.0, 7000.0]))),
        ("opponent", Arc::new(StringArray::from(vec!["9000", "8000", "7000"])) as ArrayRef),
    ])?;

    ctx.register_cache_batch("t", RecordBatch::new_empty(Arc::new(builder.finish())))?;
    //ctx.register_batch("t", data)?;

    let sql_str = "select * from t limit 1";

    let df = ctx.sql(sql_str).await?;
    let ligical_plan = df.logical_plan();

    println!("{}", ligical_plan.display_indent());

    let ligical_plan = ctx.sql(sql_str).await?.into_optimized_plan()?;
    println!("{}", ligical_plan.display_indent());
    println!("{:?}", ligical_plan.get_parameter_types()?);
    // 生成物理计划
    let execution_plan = ctx.sql(sql_str).await?.create_physical_plan().await?;

    println!("{}", DisplayableExecutionPlan::new(execution_plan.as_ref()).indent(true));

    let mut map = HashMap::new();
    map.insert("$1".to_string(), ScalarValue::Float64(Some(1.0)));
    let context = Arc::new(ExecuteCacheContext::new(map));
    
    let final_plan = execution_plan.clone_execution_plan(&context);
    //print_plan_node(&execution_plan, 0);
    //println!("{}", execution_plan.output_partitioning().partition_count());

    println!("{}", DisplayableExecutionPlan::new(final_plan.as_ref()).indent(true));

    let task_context = Arc::new(TaskContext::default());
    task_context.append_record_batch(data);

    let res = collect(final_plan, task_context).await?;
    
    res.iter().for_each(|batch| {
        println!("{:?}", batch);
    });




    Ok(())
}


#[tokio::test]
async fn cache_physical_explain_with_placeholder() -> datafusion::common::Result<()> {

    let config = SessionConfig::new().set_bool("datafusion.execution.enable_cache", true);

    // The SessionContext is the main high level API for interacting with DataFusion
    let ctx = SessionContext::new_with_config(config);
    //let ctx = SessionContext::new();

    // 表结构
    let mut builder = arrow::datatypes::SchemaBuilder::with_capacity(3_usize);
    builder.push(Field::new("biz_time", DataType::Int64, true));
    builder.push(Field::new("amount", DataType::Float64, true));
    builder.push(Field::new("opponent", DataType::Utf8, true));

    let data = RecordBatch::try_from_iter(vec![
        ("biz_time", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        ("amount", Arc::new(Float64Array::from(vec![9000.0, 8000.0, 7000.0]))),
        ("opponent", Arc::new(StringArray::from(vec!["9000", "8000", "7000"])) as ArrayRef),
    ])?;

    //ctx.register_batch("t", data)?;
    ctx.register_cache_batch("t", RecordBatch::new_empty(Arc::new(builder.finish())))?;

    let sql_str = "select count(opponent), sum(amount),now() from t where amount > $1 group by opponent";
    //let sql_str = "select sum(s.amount) as sum_f from (select amount from t order by biz_time limit 2) s";
    let df = ctx.sql(sql_str).await?;
    let ligical_plan = df.logical_plan();

    println!("{}", ligical_plan.display_indent());

    let ligical_plan = ctx.sql(sql_str).await?.into_optimized_plan()?;
    println!("{}", ligical_plan.display_indent());
    println!("{:?}", ligical_plan.get_parameter_types()?);
    // 生成物理计划
    let execution_plan = ctx.sql(sql_str).await?.create_physical_plan().await?;

    println!("{}", DisplayableExecutionPlan::new(execution_plan.as_ref()).indent(true));

    let mut map = HashMap::new();
    map.insert("$1".to_string(), ScalarValue::Float64(Some(1.0)));
    let context = Arc::new(ExecuteCacheContext::new(map));
    
    let final_plan = execution_plan.clone_execution_plan(&context);
    //print_plan_node(&execution_plan, 0);
    //println!("{}", execution_plan.output_partitioning().partition_count());

    println!("{}", DisplayableExecutionPlan::new(final_plan.as_ref()).indent(true));

    let task_context = Arc::new(TaskContext::default());
    task_context.append_record_batch(data);

    let res = collect(final_plan, task_context).await?;
    
    res.iter().for_each(|batch| {
        println!("{:?}", batch);
    });


    Ok(())
}



#[tokio::test]
async fn test_aggregate_udf() -> datafusion::common::Result<()> {
    let ctx = SessionContext::new();
    
    let mut builder = arrow::datatypes::SchemaBuilder::with_capacity(3_usize);
    builder.push(Field::new("biz_time", DataType::Int64, true));
    builder.push(Field::new("amount", DataType::Float64, true));
    builder.push(Field::new("opponent", DataType::Utf8, true));

    let data = RecordBatch::try_from_iter(vec![
        ("biz_time", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        ("amount", Arc::new(Float64Array::from(vec![9000.0, 8000.0, 7000.0]))),
        ("opponent", Arc::new(StringArray::from(vec!["9000", "8000", "7000"])) as ArrayRef),
    ])?;

    ctx.register_batch("t", data)?;

    let sql = "select avg(amount) from t";

    let df = ctx.sql(sql).await?;
    let ligical_plan = df.logical_plan();
    println!("{}", ligical_plan.display_indent());
    let ligical_plan = ctx.sql(sql).await?.into_optimized_plan()?;
    println!("{}", ligical_plan.display_indent());
    let execution_plan = ctx.sql(sql).await?.create_physical_plan().await?;
    println!("{}", DisplayableExecutionPlan::new(execution_plan.as_ref()).indent(true));

    let res = df.collect().await?;

    res.iter().for_each(|batch| {
        println!("{:?}", batch);
    });

    Ok(())
}
