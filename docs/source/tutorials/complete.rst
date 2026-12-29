The complete tutorial
=====================

The complete tutorial is the place to start: one progressive tutorial, written for a reader new to the subject,
that builds a modelled ERP (users, groups, persons and opportunities; a model, not an ERP product) from a first
database to a cluster. A chapter without code states its ideas first; then each of ten chapters starts from a
problem, says the idea in plain words before naming it, works three examples, and ends with exercises whose
solutions run and with what it does not do. A glossary gives every term the chapter that teaches it, and two pages
map SQL and ZODB concepts to those of ``proto_db``. Two in-depth tutorials continue it on the same ERP, one on
queries and one on the semantic model.

The three tutorials are Markdown, kept in the repository next to the code they run:

==============================================  ==================================================================
Tutorial                                        Where
==============================================  ==================================================================
The complete tutorial (chapters 0 to 11)        ``docs/tutorial/README.md``
The queries tutorial (7 chapters)               ``docs/tutorial/queries/README.md``
The semantic model tutorial (chapters 0 to 15)  ``docs/tutorial/semantic-model/README.md``
==============================================  ==================================================================

They are also browsable online, in the repository at
`github.com/gamarino/ProtoDB/tree/master/docs/tutorial <https://github.com/gamarino/ProtoDB/tree/master/docs/tutorial>`_.

Like the pages of this section, every code block of every chapter runs in the test suite
(``tests/docs/test_markdown_tutorials.py``), and every output shown is the one the code printed. Each chapter
also exists as a self-checking script under ``examples/tutorial/``, which compares what it prints with what its
chapter shows::

   python examples/tutorial/01_first_database.py
   python examples/tutorial/queries/01_building_queries.py
   python examples/tutorial/semantic/01_declaring_a_model.py

The topic tutorials of this section go deeper on one subject each, and the chapters link to them where they
do.
