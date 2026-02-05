// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Literal expressions for physical operations

use std::any::Any;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::{
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
use datafusion_common::{internal_err, Result};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_physical_expr_common::physical_expr::PhysicalExprClone;
use datafusion_common::cache::execute_cache_context::ExecuteCacheContext;

use crate::expressions::Literal;
use crate::physical_expr::PhysicalExpr;

/// Represents a literal value
#[derive(Debug)]
pub struct Placeholder {
    placeholder_name: String,
    data_type: Option<DataType>,
}

impl Placeholder {
    /// Create a literal value expression
    pub fn new(placeholder_name: String, data_type: Option<DataType>) -> Self {
        Self {
            placeholder_name,
            data_type,
        }
    }
}


impl PartialEq<Placeholder> for Placeholder {
    fn eq(&self, other: &Self) -> bool {
        self.placeholder_name == other.placeholder_name
    }
}

impl Eq for Placeholder {}

impl Hash for Placeholder {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.placeholder_name.hash(state)
    }
}

impl std::fmt::Display for Placeholder {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "placeholder: {}", self.placeholder_name)
    }
}


impl PhysicalExprClone for Placeholder {
    fn clone_physical_expr(&self, context: &Arc<ExecuteCacheContext>) -> Arc<dyn PhysicalExpr> {
        Arc::new(Literal::new(context.get_placeholder_mapping(&self.placeholder_name)))
    }
}


impl PhysicalExpr for Placeholder {
    /// Return a reference to Any that can be used for downcasting
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        match &self.data_type {
            None => { Ok(DataType::Null) }
            Some(data_type) => { Ok(data_type.clone()) }
        }
    }

    // 占位符这里的数据不能为空
    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, _batch: &RecordBatch) -> Result<ColumnarValue> {
        internal_err!("invoke should not be called on the PhysicalExpr, place use clone_for_execute to change literal")
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "placeholder: {}", self.placeholder_name)
    }
}

impl PartialEq<dyn Any> for Placeholder {
    fn eq(&self, other: &dyn Any) -> bool {
        let any_ref = if other.is::<Arc<dyn PhysicalExpr>>() {
            other.downcast_ref::<Arc<dyn PhysicalExpr>>()
                .unwrap()
                .as_any()
        } else if other.is::<Box<dyn PhysicalExpr>>() {
            other.downcast_ref::<Box<dyn PhysicalExpr>>()
                .unwrap()
                .as_any()
        } else {
            other
        };

        any_ref.downcast_ref::<Self>()
            .map(|x| self.placeholder_name == x.placeholder_name)
            .unwrap_or(false)
    }
}

