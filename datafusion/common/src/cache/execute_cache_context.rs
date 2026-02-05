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

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Local};

use crate::ScalarValue;

/// 物理计划缓存的时候，需要实现这个trait
pub trait PhysicalExprsClone<T> {
    /// 当我们缓存物理计划的时候,每次执行前都需要使用此函数clone一份需要被执行的物理计划,
    /// 因为一部分物理计划在执行后
    /// ，会发生变更、以及部分数据会产生缓存，每次执行前，都需要对这部分数据缓存一份
    fn clone_physical_exprs(&self, context: &Arc<ExecuteCacheContext>) -> T;
}

#[inline]
pub fn clone_option_physical_exprs<T, U>(option: &Option<T>, context: &Arc<ExecuteCacheContext>) -> Option<U>
    where
        T: PhysicalExprsClone<U>,
{
    option.as_ref().map(|item| item.clone_physical_exprs(context))
}

#[inline]
pub fn clone_vec_physical_exprs<T, U>(vec: &Vec<T>, context: &Arc<ExecuteCacheContext>) -> Vec<U>
    where
        T: PhysicalExprsClone<U>,
{
    vec.iter().map(|item| item.clone_physical_exprs(context)).collect()
}


#[inline]
pub fn clone_vec_arc_physical_exprs<T, U>(vec: &Vec<Arc<T>>, context: &Arc<ExecuteCacheContext>) -> Vec<Arc<U>>
    where
        T: PhysicalExprsClone<U>,
{
    vec.iter()
        .map(|item| {
            let new_value = item.as_ref().clone_physical_exprs(context);
            Arc::new(new_value)
        })
        .collect()
}


pub struct ExecuteCacheContext {
    // 这个Map是在context创建好后就不会变更的
    placeholder_mapping: HashMap<String, ScalarValue>,
    pub query_execution_start_time: DateTime<Local>,
}

impl ExecuteCacheContext {

    pub fn new(placeholder_mapping: HashMap<String, ScalarValue>) -> Self {
        Self {
            placeholder_mapping,
            query_execution_start_time: Local::now(),
        }
    }

    pub fn get_placeholder_mapping(&self, placeholder: &String) -> ScalarValue {
        match self.placeholder_mapping.get(placeholder) {
            None => ScalarValue::Null,
            Some(value) => value.clone(),
        }
    }

    pub fn with_query_execution_start_time(
        mut self,
        query_execution_start_time: DateTime<Local>,
    ) -> Self {
        self.query_execution_start_time = query_execution_start_time;
        self
    }


}

impl Default for ExecuteCacheContext {
    fn default() -> Self {
        Self {
            placeholder_mapping: HashMap::new(),
            query_execution_start_time: Local::now(),
        }
    }
}

pub enum SimplifyCache<T> {
    Original,
    Simplified(T),
}
