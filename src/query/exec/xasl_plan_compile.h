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
 * xasl_plan_compile.h - makes what the client sends to the server for a statement (CBRD-28929)
 */

#ifndef _XASL_PLAN_COMPILE_H_
#define _XASL_PLAN_COMPILE_H_

#include "xasl_plan_blob.h"

struct xasl_node;
struct xasl_stream;

extern int xasl_plan_compile (const struct xasl_node *xasl, struct xasl_stream *stream);

#if defined (CUBRID_UNIT_TEST_ENABLED)
/* unit_tests/exec: called with every plan xasl_plan_compile () made and checked, NULL for no call */
extern void (*exec_test_Plan_compiled) (const XASL_PLAN_BLOB * plan);
#endif

#endif /* _XASL_PLAN_COMPILE_H_ */
