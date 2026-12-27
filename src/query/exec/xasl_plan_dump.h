/*
 * Copyright 2016 CUBRID Corporation
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 */

/*
 * xasl_plan_dump.h - a read-only plan as text, for a developer (CBRD-28964)
 *
 * In a debugger: call xasl_plan_dump (fp, plan, plan->total_bytes). A client with xasl_debug_dump=yes prints each plan it
 * sends. The plan need not be a valid one: nothing is read past byte_len, and what lies outside is printed as such. Takes
 * no memory.
 */

#ifndef _XASL_PLAN_DUMP_H_
#define _XASL_PLAN_DUMP_H_

#include <stddef.h>
#include <stdio.h>

#include "xasl_plan_blob.h"

extern void xasl_plan_dump (FILE * fp, const XASL_PLAN_BLOB * plan, size_t byte_len);

#endif /* _XASL_PLAN_DUMP_H_ */
