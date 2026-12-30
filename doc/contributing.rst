Contributing
============

There are lots of ways to contribute, from adding new features via pull
requests to opening issues for missing features. Check out our
`issues list <https://github.com/mindroom-ai/mindroom-nio/issues>`_ and
filter for good first issues to find something we think you could tackle.

Prerequisites
-------------

Install `uv <https://docs.astral.sh/uv/getting-started/installation/>`_ and run the following from the repository root:

.. code-block:: sh

    uv sync --locked

This creates the project virtual environment and installs the locked dependencies, including the default ``dev`` group.
The ``dev`` group includes the encrypted-store dependencies; libolm is not required.


.. _Testing:

Testing
-------

As you write, you may want to test your changes. You can add new tests and test
files in ``tests/`` to be picked up by pytest. To run the full test suite
(please do this before submitting your pull request!), run

.. code-block:: sh

    uv run --locked pytest --benchmark-disable


If you only want to test your changes (and not run all of the test suite), you can run the following:

.. code-block:: sh

    uv run --locked pytest --benchmark-disable tests/your-test.py


Getting ready for a pull request
--------------------------------

`Get early feedback. <https://requests.readthedocs.io/en/master/dev/contributing/#get-early-feedback>`_
You don't need to perfect your changes to submit them; early feedback can help
guide you in the right direction, especially if you're struggling.

Make sure any new classes or methods you've added are properly documented, and if you've changed any existing methods make sure their docstrings are still up-to-date. It's really important to have good documentation because you encourage other people to use that great feature you just added!

Before you submit your code for discussion, please make sure your code passes
the test suite by reading Testing_.
To run the CI type check locally, set the ``MYPYPATH`` environment variable to ``src`` from the repository root, then run:

.. code-block:: sh

    uv run --locked mypy -p nio --warn-redundant-casts --no-incremental

When ready, push your changes to your fork and open a pull request against
`mindroom-ai/mindroom-nio <https://github.com/mindroom-ai/mindroom-nio/pulls>`_.
Give us a bit of a description of what changes you've made and why. If
you are trying to close an open issue, you can link to it just by writing
"Closes #104" in the description.

Adding documentation
--------------------

Writing might be hard, but with a few instructions we'll get you started. As
you code, you can just write docstrings in your classes and methods, but if you
want to document the architecture of nio (and we'd love if you did!) you can
help us write documentation in the `reStructuredText
<http://www.sphinx-doc.org/en/master/usage/restructuredtext/basics.html>`_
format.

To preview changes to the ``.rst`` files in ``doc/``, build the HTML from the repository root using the ``docs`` extra:

.. code-block:: sh

    uv run --locked --extra docs sphinx-build -M html doc doc/build

Open ``doc/build/html/index.html`` to review the result.
